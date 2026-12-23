from typing import List, Sequence
from PIL import Image as PILImage
from inferio.model import InferenceModel
from inferio.inferio_types import PredictionInput
from inferio.impl.utils import (
    assemble_slots,
    clear_cache,
    cuda_capability,
    decode_image_inputs,
    get_device,
    run_with_oom_retry,
    select_dtype,
)
import logging

logger = logging.getLogger(__name__)

DEFAULT_OCR_PROMPT = "Extract all text from the image."

class DotsOCRModel(InferenceModel):
    def __init__(
        self,
        model_name: str = "rednote-hilab/dots.ocr",
        prompt: str = DEFAULT_OCR_PROMPT,
        gpu: bool = True,
        dtype: str | None = None,
        enable_batching: bool = True,
        batch_size: int = 4,
        max_new_tokens: int = 128,
        do_sample: bool = True,
        temperature: float = 0.7,
        top_p: float = 0.9,
    ):
        self.model_name = model_name
        self.prompt = prompt
        self.gpu = gpu
        self.dtype = dtype
        self.enable_batching = enable_batching
        self.batch_size = batch_size
        self._model_loaded = False
        self.max_new_tokens = max_new_tokens
        self.do_sample = do_sample
        self.temperature = temperature
        self.top_p = top_p

    @classmethod
    def name(cls) -> str:
        return "dotsocr"

    def load(self) -> None:
        if self._model_loaded:
            return

        import torch
        from transformers import (
            AutoImageProcessor,
            AutoModelForCausalLM,
            AutoTokenizer,
            Qwen2_5_VLProcessor,
            Qwen2VLVideoProcessor,
        )
        from inferio.hf_offline import allow_offline_tokenizer_loads

        allow_offline_tokenizer_loads()

        # get_device() may drop CUDA devices the torch build has no
        # kernels for; use_gpu must follow its verdict.
        dev = (
            get_device()[0]
            if self.gpu and torch.cuda.is_available()
            else torch.device("cpu")
        )
        use_gpu = dev.type == "cuda"

        # Backstop for the registry's min_compute_capability floor: a clear
        # refusal instead of an opaque CUDA error from bf16/FA2 kernels.
        if use_gpu:
            cap = cuda_capability(dev)
            if cap is not None and cap < (8, 0):
                raise RuntimeError(
                    "dots.ocr requires an NVIDIA GPU with compute "
                    "capability >= 8.0 (Ampere) for bfloat16 + "
                    f"FlashAttention 2; detected {cap[0]}.{cap[1]}. "
                    "Use another OCR model on this GPU."
                )

        self.model = AutoModelForCausalLM.from_pretrained(
            self.model_name,
            trust_remote_code=True,
            torch_dtype=select_dtype(
                dev, "bf16", explicit=self.dtype, logger=logger
            ),
            attn_implementation="flash_attention_2",
        ).to(dev)

        # The model's own processor class passes no video processor, which
        # current transformers refuses. This builds the same one with it.
        tokenizer = AutoTokenizer.from_pretrained(self.model_name)
        tokenizer.padding_side = "left"
        tokenizer.image_token = "<|imgpad|>"
        tokenizer.image_token_id = tokenizer.convert_tokens_to_ids(
            tokenizer.image_token
        )
        files, _ = Qwen2_5_VLProcessor.get_processor_dict(self.model_name)
        self.processor = Qwen2_5_VLProcessor(
            AutoImageProcessor.from_pretrained(self.model_name),
            tokenizer,
            Qwen2VLVideoProcessor(),
            chat_template=files["chat_template"],
        )
        self.device = self.model.device

        self._model_loaded = True

    def predict(self, inputs: Sequence[PredictionInput]) -> List[dict]:
        self.load()

        # Undecodable payloads are excluded before the batch is assembled and
        # come back as error slots (docs/inferio-worker-protocol.md).
        images, kept, slots = decode_image_inputs(
            inputs, what="dots.ocr", logger=logger
        )

        # OOM halving replaces the old broad per-chunk fallback; non-OOM
        # errors now surface to the dispatcher's per-request fallback.
        if self.enable_batching and len(images) > 1:
            results = run_with_oom_retry(
                self._predict_batch,
                images,
                initial_chunk_size=self.batch_size,
                logger=logger,
            )
        else:
            # chunk size 1 so a single-input OOM raises the classified
            # batch-1 error here too, not a raw torch one.
            results = run_with_oom_retry(
                lambda chunk: [self._predict_single(img) for img in chunk],
                images,
                initial_chunk_size=1,
                logger=logger,
            )
        return assemble_slots(len(inputs), kept, results, slots)

    def _create_messages(self, image: PILImage.Image):
        return [
            {
                "role": "user",
                "content": [
                    {"type": "image", "image": image},
                    {"type": "text", "text": self.prompt},
                ],
            }
        ]

    def _predict_batch(self, images: List[PILImage.Image]) -> List[dict]:
        import torch

        all_messages = [self._create_messages(img) for img in images]
        
        texts = [self.processor.apply_chat_template(
            messages, tokenize=False, add_generation_prompt=True
        ) for messages in all_messages]

        inputs_processed = self.processor(
            text=texts,
            images=images,
            return_tensors="pt",
            padding=True,
        ).to(self.device)
        
        with torch.no_grad():
            generated_ids = self.model.generate(
                **inputs_processed,
                max_new_tokens=self.max_new_tokens,
                use_cache=True,
                do_sample=self.do_sample,
                temperature=self.temperature,
                top_p=self.top_p,
            )
        
        generated_ids_trimmed = [
            out_ids[len(in_ids):] 
            for in_ids, out_ids in zip(inputs_processed.input_ids, generated_ids)
        ]

        generated_texts = self.processor.batch_decode(
            generated_ids_trimmed, skip_special_tokens=True, clean_up_tokenization_spaces=False
        )

        return [{ "transcription": text.strip(), "confidence": 1.0 } for text in generated_texts]


    def _predict_single(self, image: PILImage.Image) -> dict:
        import torch

        messages = self._create_messages(image)
        text = self.processor.apply_chat_template(
            messages, tokenize=False, add_generation_prompt=True
        )

        inputs_processed = self.processor(
            text=[text],
            images=[image],
            return_tensors="pt",
        ).to(self.device)

        with torch.no_grad():
            generated_ids = self.model.generate(
                **inputs_processed,
                max_new_tokens=self.max_new_tokens,
                use_cache=True,
                do_sample=self.do_sample,
                temperature=self.temperature,
                top_p=self.top_p,
            )
        
        generated_ids_trimmed = generated_ids[:, inputs_processed.input_ids.shape[1]:]
        generated_text = self.processor.batch_decode(generated_ids_trimmed, skip_special_tokens=True)[0]

        return {
            "transcription": generated_text.strip(),
            "confidence": 1.0,
        }

    def unload(self) -> None:
        if self._model_loaded:
            del self.model
            del self.processor
            clear_cache()
            self._model_loaded = False

IMPL_CLASS = DotsOCRModel
