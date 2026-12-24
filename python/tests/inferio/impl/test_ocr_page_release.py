"""The OCR impls hold each page once through the model call: the decoded PIL
images are released as they are copied into the arrays the model reads.
Torch-free, doctr-free and easyOCR-free: the models are fakes."""

from __future__ import annotations

import gc
import io
import weakref
from types import SimpleNamespace

from PIL import Image

import inferio.impl.eocr as eocr
import inferio.impl.ocr as ocr
from inferio.inferio_types import PredictionInput


def png(shade: int) -> bytes:
    buffer = io.BytesIO()
    Image.new("RGB", (64, 48), (shade, shade, shade)).save(buffer, format="PNG")
    return buffer.getvalue()


def page() -> SimpleNamespace:
    word = SimpleNamespace(value="hi", confidence=0.9)
    line = SimpleNamespace(words=[word])
    return SimpleNamespace(
        blocks=[SimpleNamespace(lines=[line])],
        language={"value": "en", "confidence": 0.5},
    )


def test_decoded_pages_are_released_before_the_model_runs(monkeypatch):
    decoded: list[weakref.ref] = []
    real_decode = ocr.decode_image_inputs

    def recording_decode(inputs, **kwargs):
        images, kept, slots = real_decode(inputs, **kwargs)
        decoded.extend(weakref.ref(image) for image in images)
        return images, kept, slots

    alive_at_call: list[int] = []
    shapes: list[tuple] = []

    def fake_model(arrays):
        gc.collect()
        alive_at_call.append(sum(ref() is not None for ref in decoded))
        shapes.extend(array.shape for array in arrays)
        return SimpleNamespace(pages=[page() for _ in arrays])

    monkeypatch.setattr(ocr, "decode_image_inputs", recording_decode)
    model = ocr.DoctrModel("db_resnet50", "crnn_mobilenet_v3_small")
    model._model_loaded = True
    model.model = fake_model

    inputs = [PredictionInput(data={}, file=png(shade)) for shade in (10, 200)]
    outputs = model.predict(inputs)
    model._model_loaded = False  # nothing to unload at teardown

    assert len(decoded) == 2
    assert alive_at_call == [0]
    assert shapes == [(48, 64, 3), (48, 64, 3)]
    assert [output["transcription"] for output in outputs] == ["hi", "hi"]


def test_easyocr_releases_decoded_pages_before_reading(monkeypatch):
    decoded: list[weakref.ref] = []
    real_decode = eocr.decode_image_inputs

    def recording_decode(inputs, **kwargs):
        images, kept, slots = real_decode(inputs, **kwargs)
        decoded.extend(weakref.ref(image) for image in images)
        return images, kept, slots

    alive_at_read: list[int] = []

    class Reader:
        def readtext(self, image, **params):
            gc.collect()
            alive_at_read.append(sum(ref() is not None for ref in decoded))
            return [[[[0, 0], [1, 0], [1, 1], [0, 1]], "hi", 0.9]]

    monkeypatch.setattr(eocr, "decode_image_inputs", recording_decode)
    model = eocr.EasyOCRModel(languages=["en"], enable_batching=False)
    model.load = lambda: None
    model.model = Reader()
    model._model_loaded = True

    inputs = [PredictionInput(data={}, file=png(shade)) for shade in (10, 200)]
    outputs = model.predict(inputs)
    model._model_loaded = False  # nothing to unload at teardown

    assert len(decoded) == 2
    assert alive_at_read == [0, 0]
    assert len(outputs) == 2
