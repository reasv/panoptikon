from __future__ import annotations

import logging
from typing import List, Sequence, Union

from inferio.impl.utils import (
    ERROR_SLOT_KEY,
    assemble_slots,
    clear_cache,
    get_device,
    load_image_or_slot,
    run_with_oom_retry,
    select_dtype,
    serialize_array,
)
from inferio.inferio_types import PredictionInput
from inferio.model import InferenceModel

logger = logging.getLogger(__name__)


# A full 8,192-token Qwen attention matrix uses 4 or 8 GiB in fp32
# before softmax. Target 128 MiB of scores per call on Metal.
_MAX_SCORES = 32 * 1024 * 1024


def _sliced_sdpa(module, query, key, value, attention_mask, is_causal=None, **kwargs):
    """Slice the queries of a full embedding pass, preserving every key."""
    import torch
    from transformers.integrations.sdpa_attention import sdpa_attention_forward

    batch, heads, length, _ = query.shape
    keys = key.shape[2]
    rows = max(1, _MAX_SCORES // (batch * heads * keys))
    if length <= rows:
        return sdpa_attention_forward(
            module, query, key, value, attention_mask, is_causal=is_causal, **kwargs
        )

    # Keep every key. An implicit causal mask would start at zero for each
    # slice, so make its offset explicit. A provided mask includes padding.
    if is_causal is None:
        is_causal = attention_mask is None and module.is_causal
    parts = []
    for start in range(0, length, rows):
        stop = min(start + rows, length)
        mask = attention_mask
        if is_causal:
            mask = torch.arange(keys, device=query.device) <= torch.arange(
                start, stop, device=query.device
            )[:, None]
        elif mask is not None and mask.size(-2) != 1:
            mask = mask[..., start:stop, :]
        part, _ = sdpa_attention_forward(
            module, query[:, :, start:stop], key, value, mask, is_causal=False, **kwargs
        )
        parts.append(part)
    return torch.cat(parts, dim=1), None


def _metal_attention() -> str:
    from transformers import AttentionInterface, AttentionMaskInterface
    from transformers.masking_utils import sdpa_mask

    name = "panoptikon_qwen_metal"
    AttentionInterface.register(name, _sliced_sdpa)
    AttentionMaskInterface.register(name, sdpa_mask)
    return name


class Qwen3VLEmbeddingModel(InferenceModel):
    """
    Qwen3-VL embedding model wrapper.

    Supports per-input embeddings for:
    - text only: {"text": "..."}
    - image only: uploaded file bytes OR {"image": "..."} / {"image_url": "..."} (paths/URLs/base64 supported by qwen-vl-utils)
    - text + image: combine both in the same input
    """

    # Every input's tokens are padded to the longest of the batch. Padded to
    # twice its tokens, a batch peaks up to 15 % above its price.
    max_padding = 2.0

    def __init__(
        self,
        model_name_or_path: str,
        *,
        torch_dtype: str | None = None,
        attn_implementation: str | None = None,
        init_args: dict | None = None,
    ) -> None:
        self.model_name_or_path = model_name_or_path
        self.torch_dtype = torch_dtype
        self.attn_implementation = attn_implementation
        self.init_args = init_args or {}

        self._model_loaded: bool = False
        self.embedder = None
        # Halve a padded batch on OOM, as the other impls do. Metal keeps
        # its separately qualified behaviour: the window fails.
        self._halve_on_oom: bool = False

    @classmethod
    def name(cls) -> str:
        return "qwen3-vl-embedding"

    def load(self) -> None:
        if self._model_loaded:
            return
        from inferio.impl.deps.qwen_3_vl_embedding import Qwen3VLEmbedder
        from inferio.hf_offline import allow_offline_tokenizer_loads

        allow_offline_tokenizer_loads()

        # The checkpoints ship bf16. Left unset, transformers would load
        # them in fp32 at twice the memory.
        device = get_device()[0]
        dtype = select_dtype(
            device, "bf16", explicit=self.torch_dtype or None, logger=logger
        )
        attention = self.attn_implementation
        if device.type == "mps" and attention == "sdpa":
            attention = _metal_attention()
        self.embedder = Qwen3VLEmbedder(
            model_name_or_path=self.model_name_or_path,
            device=device,
            torch_dtype=dtype,
            attn_implementation=attention,
            **(self.init_args or {}),
        )
        self._halve_on_oom = device.type != "mps"
        self._model_loaded = True

    def predict(self, inputs: Sequence[PredictionInput]) -> Sequence[Union[bytes, dict, list, str]]:
        self.load()
        assert self.embedder is not None

        payloads: List[dict] = []
        kept: List[int] = []
        slots: List[tuple] = []
        for idx, input_item in enumerate(inputs):
            payload: dict = {}
            if isinstance(input_item.data, dict):
                if "text" in input_item.data:
                    payload["text"] = input_item.data["text"]
                if "image" in input_item.data:
                    payload["image"] = input_item.data["image"]
                if "image_url" in input_item.data:
                    payload["image_url"] = input_item.data["image_url"]

            if input_item.file:
                # An undecodable payload takes its own slot instead of the
                # whole batch (docs/inferio-worker-protocol.md) — but only if
                # it leaves nothing to embed. This model is multimodal: an
                # input carrying text as well as a file still has a complete,
                # embeddable payload without the image, and slotting it would
                # throw away work the model can do (and record a verdict on
                # an input the model did not actually fail).
                image, slot = load_image_or_slot(input_item.file)
                if slot is not None:
                    if not payload:
                        slots.append((idx, slot))
                        continue
                    logger.warning(
                        "Dropping an undecodable image from input %d; "
                        "embedding its text payload alone: %s",
                        idx,
                        slot[ERROR_SLOT_KEY]["message"],
                    )
                else:
                    payload["image"] = image

            if not payload:
                raise ValueError("Each input must provide at least 'text' and/or an image.")

            payloads.append(payload)
            kept.append(idx)

        embedder = self.embedder

        def embed(chunk: List[dict]) -> List[bytes]:
            embeddings = embedder.process(chunk)
            # numpy has no bf16: cast before converting.
            embeddings_np = embeddings.detach().float().cpu().numpy()
            return [serialize_array(row) for row in embeddings_np]

        results: List[bytes] = []
        if payloads:
            # One dense text pads every neighbour to its length. Halving
            # turns an OOM into smaller calls; the worker reports it as a
            # negative sample and caps the rest of the window.
            results = (
                run_with_oom_retry(embed, payloads, logger=logger)
                if self._halve_on_oom
                else embed(payloads)
            )
        return assemble_slots(len(inputs), kept, results, slots)

    def processed_tokens(self, inputs: Sequence[PredictionInput]) -> List[int | None]:
        """Each text-only input's sequence length after the chat template,
        truncation and Metal's 64-token padding step, or None. Byte prices
        undercount dense text (digits, OCR noise, markup) by up to 4x. The
        worker uses this on every device to bound padded batches. Keep the
        tokenizer arguments aligned with `Qwen3VLEmbedder._preprocess_inputs`."""
        embedder = self.embedder
        lengths: List[int | None] = [None] * len(inputs)
        if embedder is None:
            return lengths
        for idx, input_item in enumerate(inputs):
            data = input_item.data
            if input_item.file or not isinstance(data, dict):
                continue
            text = data.get("text")
            if not isinstance(text, str) or "image" in data or "image_url" in data:
                continue
            try:
                conversation = embedder.format_model_input(text=text)
                prompt = embedder.processor.apply_chat_template(
                    [conversation], add_generation_prompt=True, tokenize=False
                )[0]
                ids = embedder.processor.tokenizer(
                    prompt, truncation=True, max_length=embedder.max_length,
                    padding=True, pad_to_multiple_of=embedder.text_padding,
                )["input_ids"]
                lengths[idx] = len(ids)
            except Exception as exc:  # the guard falls back to the price
                logger.debug("could not count tokens for input %d: %s", idx, exc)
        return lengths

    def unload(self) -> None:
        if self._model_loaded:
            try:
                del self.embedder
            finally:
                self.embedder = None
                clear_cache()
                self._model_loaded = False


IMPL_CLASS = Qwen3VLEmbeddingModel
