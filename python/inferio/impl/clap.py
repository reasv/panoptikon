import logging
from typing import List, Sequence, Tuple, Type, TypeVar, Union

import numpy as np

from inferio.impl.utils import (
    clear_cache,
    deserialize_array,
    get_device,
    run_with_oom_retry,
    serialize_array,
)
from inferio.model import InferenceModel
from inferio.inferio_types import PredictionInput

logger = logging.getLogger(__name__)


class ClapModel(InferenceModel):
    def __init__(
        self,
        model_name: str,
        sample_rate: int = 48000,
        init_args: dict = {},
    ):
        self.model_name: str = model_name
        # Must match `input_spec.opts.sample_rate`: the extractor does not
        # resample, and raises on a mismatch.
        self.sample_rate: int = int(sample_rate)
        self.init_args = init_args
        self._model_loaded: bool = False

    @classmethod
    def name(cls) -> str:
        return "clap"

    def load(self) -> None:
        if self._model_loaded:
            return
        from transformers import AutoTokenizer, ClapModel, ClapProcessor
        from inferio.hf_offline import allow_offline_tokenizer_loads

        allow_offline_tokenizer_loads()

        self.model = ClapModel.from_pretrained(self.model_name)  # type: ignore
        processor = ClapProcessor.from_pretrained(
            self.model_name
        )  # type: ignore
        assert not isinstance(
            processor, tuple
        ), "Expected single preprocess function"
        self.preprocess = processor
        self.devices = get_device()
        self.device = (
            self.devices[0] if isinstance(self.devices, list) else self.devices
        )
        self.model.eval().to(self.device)  # type: ignore
        self.tokenizer = AutoTokenizer.from_pretrained(self.model_name)
        self._model_loaded = True

    def predict(
        self, inputs: Sequence[PredictionInput]
    ) -> Sequence[Union[bytes, dict, list, str]]:
        import torch

        # Ensure the model is loaded
        self.load()

        text_inputs: List[Tuple[int, str]] = []
        audio_inputs: List[Tuple[int, np.ndarray]] = []
        results: List[None | bytes] = [None] * len(inputs)

        # Separate text and audio inputs, storing their original indices
        for idx, input_item in enumerate(inputs):
            if input_item.file:
                audio: np.ndarray = deserialize_array(input_item.file)
                audio_inputs.append((idx, audio))
            else:
                assert isinstance(
                    input_item.data, dict
                ), "Input must be a dictionary"
                assert "text" in input_item.data, "Input must have 'text' key"
                text_inputs.append((idx, input_item.data["text"]))

        # Use inference_mode for optimized inference
        with torch.inference_mode():
            # Process text inputs if any
            if text_inputs:
                indices, texts = zip(*text_inputs)

                def embed_texts(chunk: List[str]) -> List[bytes]:
                    tokens = self.tokenizer(
                        chunk, padding=True, return_tensors="pt"
                    ).to(self.device)
                    features = self.model.get_text_features(
                        **tokens  # type: ignore
                    )
                    return [serialize_array(row) for row in features.cpu().numpy()]

                for idx, result in zip(
                    indices, run_with_oom_retry(embed_texts, texts, logger=logger)
                ):
                    results[idx] = result

            # Process audio inputs if any
            if audio_inputs:
                indices, audios = zip(*audio_inputs)

                def embed_audios(chunk: List[np.ndarray]) -> List[bytes]:
                    processed = self.preprocess(
                        audios=chunk,
                        sampling_rate=self.sample_rate,
                        return_tensors="pt",
                    ).to(self.device)
                    features = self.model.get_audio_features(
                        **processed  # type: ignore
                    )
                    return [serialize_array(row) for row in features.cpu().numpy()]

                for idx, result in zip(
                    indices, run_with_oom_retry(embed_audios, audios, logger=logger)
                ):
                    results[idx] = result

        output = [res for res in results if res is not None]
        assert len(output) == len(
            inputs
        ), "Mismatched output length and input length"
        return output

    def unload(self) -> None:
        if self._model_loaded:
            del self.model
            del self.tokenizer
            del self.preprocess
            clear_cache()
            self._model_loaded = False

IMPL_CLASS = ClapModel