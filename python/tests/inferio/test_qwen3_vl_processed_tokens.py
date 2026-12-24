import sys
from types import SimpleNamespace

import pytest

from inferio.impl import utils
from inferio.impl.qwen3_vl import Qwen3VLEmbeddingModel
from inferio.inferio_types import PredictionInput


class FakeEmbedder:
    max_length = 10
    text_padding = 2

    def format_model_input(self, text=None):
        return [{"role": "user", "content": [{"type": "text", "text": text}]}]

    class processor:
        @staticmethod
        def apply_chat_template(convs, add_generation_prompt, tokenize):
            return ["<s>" + c[0]["content"][0]["text"] for c in convs]

        @staticmethod
        def tokenizer(prompt, truncation, max_length, padding, pad_to_multiple_of):
            ids = list(prompt[:max_length] if truncation else prompt)
            if padding:
                ids += [0] * (-len(ids) % pad_to_multiple_of)
            return {"input_ids": ids}


def test_processed_tokens_counts_text_only_inputs_after_template_and_truncation():
    model = Qwen3VLEmbeddingModel("unused")
    inputs = [
        PredictionInput(data={"text": "ab"}, file=None),
        PredictionInput(data={"text": "a" * 50}, file=None),
        PredictionInput(data={"text": "ab"}, file=b"img"),
        PredictionInput(data={"text": "ab", "image": "x"}, file=None),
        PredictionInput(data="plain", file=None),
    ]
    assert model.processed_tokens(inputs) == [None] * 5, "unloaded: no reading"
    model.embedder = FakeEmbedder()
    assert model.processed_tokens(inputs) == [6, 10, None, None, None]


class FakeOom(Exception):
    pass


class FakeEmbeddings:
    def __init__(self, rows):
        self.rows = rows

    def detach(self):
        return self

    float = cpu = detach

    def numpy(self):
        import numpy as np

        return np.array(self.rows, dtype=np.float32)


class OomEmbedder:
    """Out of memory above two payloads; embeds each text as its length."""

    def __init__(self):
        self.calls = []

    def process(self, payloads):
        self.calls.append(len(payloads))
        if len(payloads) > 2:
            raise FakeOom("CUDA out of memory. Tried to allocate 6.00 GiB")
        return FakeEmbeddings([[float(len(p["text"]))] for p in payloads])


@pytest.mark.parametrize("halve", [True, False], ids=["cuda", "metal"])
def test_predict_halves_a_padded_batch_on_oom_except_on_metal(monkeypatch, halve):
    """One dense text pads all its neighbours. Off Metal the impl halves the
    call instead of failing the request; the worker sees the halving."""
    cuda = SimpleNamespace(OutOfMemoryError=FakeOom, is_available=lambda: False)
    monkeypatch.setitem(sys.modules, "torch", SimpleNamespace(cuda=cuda))
    model = Qwen3VLEmbeddingModel("unused")
    model.embedder = OomEmbedder()
    monkeypatch.setattr(model, "load", lambda: None)
    model._halve_on_oom = halve
    inputs = [
        PredictionInput(data={"text": "x" * n}, file=None) for n in (1, 2, 3, 4)
    ]
    halvings = utils.total_oom_halvings()
    if not halve:
        with pytest.raises(FakeOom):
            model.predict(inputs)
        assert model.embedder.calls == [4]
        return
    outputs = model.predict(inputs)
    assert [utils.deserialize_array(out).tolist() for out in outputs] == [
        [1.0], [2.0], [3.0], [4.0]
    ]
    assert model.embedder.calls == [4, 2, 2]
    assert utils.total_oom_halvings() == halvings + 1


@pytest.mark.parametrize("rows", [1, 3])
def test_predict_rejects_misaligned_chunk_outputs(monkeypatch, rows):
    cuda = SimpleNamespace(OutOfMemoryError=FakeOom, is_available=lambda: False)
    monkeypatch.setitem(sys.modules, "torch", SimpleNamespace(cuda=cuda))
    model = Qwen3VLEmbeddingModel("unused")
    model.embedder = SimpleNamespace(process=lambda _: FakeEmbeddings([[1.0]] * rows))
    monkeypatch.setattr(model, "load", lambda: None)
    model._halve_on_oom = True
    inputs = [PredictionInput(data={"text": "a"}, file=None) for _ in range(2)]
    with pytest.raises(RuntimeError, match="process_chunk returned"):
        model.predict(inputs)
