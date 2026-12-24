import io
from concurrent.futures import ThreadPoolExecutor, as_completed
from math import exp
from typing import Iterable, List, Sequence, Tuple, Type

import numpy as np

from inferio.impl.utils import (
    clear_cache,
    deserialize_array,
    get_device,
    select_ct2_compute_type,
)
from inferio.model import InferenceModel
from inferio.inferio_types import PredictionInput

class FasterWhisperModel(InferenceModel):
    def __init__(
        self,
        model_name: str,
        compute_type: str | None = None,
        init_args: dict = {},
        inf_args: dict = {},
    ):
        self.model_name: str = model_name
        self.init_args = dict(init_args)
        # A compute_type in init_args used to TypeError against the hardcoded
        # kwarg below; treat it as the explicit override instead.
        self.compute_type: str | None = compute_type or self.init_args.pop(
            "compute_type", None
        )
        self.inf_args = inf_args
        self._model_loaded: bool = False

    @classmethod
    def name(cls) -> str:
        return "faster_whisper"

    def load(self) -> None:
        import ctranslate2
        import torch
        from faster_whisper import WhisperModel

        if self._model_loaded:
            return

        self.devices = get_device()
        self.devices = [
            self.devices[0]
        ]  # Disable multi-GPU due to https://github.com/SYSTRAN/faster-whisper/issues/149
        # ROCm torch also spells an AMD device "cuda". The PyPI CT2
        # wheel has no ROCm backend and its probe on a mixed host would
        # find an unrelated NVIDIA card outside the HIP pin.
        cuda = (
            self.devices[0].type == "cuda"
            and not getattr(torch.version, "hip", None)
            and ctranslate2.get_cuda_device_count() > 0
        )
        kind = "cuda" if cuda else "cpu"
        self.model = WhisperModel(
            model_size_or_path=self.model_name,
            # `auto` for CUDA: it falls back to the CPU on a CT2 build without
            # CUDA, where an explicit `cuda` would raise.
            device="auto" if kind == "cuda" else "cpu",
            # device_index=[i for i in range(len(self.devices))],
            compute_type=select_ct2_compute_type(
                "float16", explicit=self.compute_type, device_kind=kind
            ),
            # num_workers=len(self.devices),
            **self.init_args,
        )
        # CT2 owns its CUDA allocations. Its resolved device is the
        # authority because "auto" can fall back to the CPU.
        engine = getattr(self.model, "model", None)
        actual = getattr(engine, "device", None)
        if actual not in ("cpu", "cuda"):
            actual = None if cuda else "cpu"
        self._inferio_external_device_kind = actual
        self._model_loaded = True

    def unload(self) -> None:
        if self._model_loaded:
            del self.model
            clear_cache()
            self._model_loaded = False

    def predict(self, inputs: Sequence[PredictionInput]) -> List[dict]:
        from faster_whisper.transcribe import Segment, TranscriptionInfo

        self.load()
        configs = [inp.data for inp in inputs]
        assert all(
            isinstance(inp, dict) or inp is None for inp in configs
        ), "Input data must be dicts or None"
        input_files: List[bytes] = [inp.file for inp in inputs]  # type: ignore
        assert all(
            isinstance(inp, bytes) for inp in input_files
        ), "Inputs must be files"

        audio_inputs: List[np.ndarray] = []
        for file in input_files:
            audio: np.ndarray = deserialize_array(file)
            audio_inputs.append(audio)

        num_devices = len(self.devices)

        def get_args(idx: int):
            config = configs[idx]
            if config is None:
                return {}
            assert isinstance(config, dict), "Config must be a dict"
            return config.get("args", {})

        def process_audio(audio, idx):
            return self.model.transcribe(
                audio=audio, **self.inf_args, **get_args(idx)
            )

        if num_devices > 1:
            with ThreadPoolExecutor(max_workers=num_devices) as executor:
                future_to_audio = {
                    executor.submit(process_audio, audio, i): i
                    for i, audio in enumerate(audio_inputs)
                }
                transcriptions: List[
                    Tuple[Iterable[Segment], TranscriptionInfo]
                ] = [None] * len(
                    audio_inputs
                )  # type: ignore
                for future in as_completed(future_to_audio):
                    index = future_to_audio[future]
                    transcriptions[index] = future.result()
        else:
            transcriptions = [
                process_audio(audio, i) for i, audio in enumerate(audio_inputs)
            ]
        # Remove all None values
        initial_length = len(transcriptions)
        transcriptions = [
            transcription for transcription in transcriptions if transcription
        ]
        assert (
            len(transcriptions) == initial_length
        ), "None values found in transcriptions"

        outputs: List[dict] = []
        for (segments, info), config in zip(transcriptions, configs):
            if isinstance(config, dict):
                threshold = config.get("threshold")
                assert (
                    isinstance(threshold, float) or threshold is None
                ), f"Threshold must be a float, got {threshold} ({type(threshold)})"
            else:
                threshold = None

            segment_list = [
                (segment.text, exp(segment.avg_logprob))
                for segment in segments
                if not threshold or exp(segment.avg_logprob) >= threshold
            ]
            text_segments = [segment[0] for segment in segment_list]
            merged_text = "\n".join(text_segments)

            merged_text = merged_text.strip()
            average_confidence = (
                sum(segment[1] for segment in segment_list) / len(segment_list)
                if len(segment_list) > 0
                else None
            )
            outputs.append(
                {
                    "transcription": merged_text,
                    "confidence": average_confidence,
                    "language": info.language,
                    "language_confidence": info.language_probability,
                }
            )
        return outputs

IMPL_CLASS = FasterWhisperModel
