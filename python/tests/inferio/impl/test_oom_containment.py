"""An out-of-memory batch shrinks inside the call for every batched local
model, so a wrong memory estimate costs time and never a failed request."""

import inspect
import tomllib
from pathlib import Path

import numpy as np
import pytest
import torch

import inferio.impl.clap as clap
import inferio.impl.sentence_transformers as st
from inferio.impl.utils import deserialize_array, serialize_array
from inferio.inferio_types import PredictionInput

LIMIT = 8


def _allocate(calls: list[int], size: int) -> None:
    calls.append(size)
    if size > LIMIT:
        raise torch.cuda.OutOfMemoryError("CUDA out of memory.")


class _Tokenizer:
    """One token per character, plus two special tokens."""

    def __call__(self, texts, truncation, verbose):
        return {"input_ids": [self.encode(text) for text in texts]}

    def encode(self, text, truncation=False):
        return [0] * (len(text) + 2)


class _Encoder:
    tokenizer = _Tokenizer()
    max_seq_length = 40

    def __init__(self):
        self.calls: list[int] = []

    def encode(self, texts, normalize_embeddings, batch_size):
        assert batch_size == len(texts)
        assert [len(t) for t in texts] == sorted(map(len, texts), reverse=True)
        _allocate(self.calls, batch_size)
        return np.array([[len(text)] for text in texts], dtype=np.float32)


def _text_model() -> st.SentenceTransformersModel:
    model = st.SentenceTransformersModel("unused")
    model.model, model.pool, model._model_loaded = _Encoder(), None, True
    model.load = lambda: None
    model.unload = lambda: None
    return model


def _texts(count: int) -> list[PredictionInput]:
    return [
        PredictionInput(data={"text": "7" * (1 + i % 30)}, file=None)
        for i in range(count)
    ]


def test_text_embeddings_halve_and_keep_input_order():
    model = _text_model()
    outputs = [deserialize_array(o) for o in model.predict(_texts(32))]
    assert model.model.calls == [32, 16, 8, 8, 8, 8]
    assert [int(o[0][0]) for o in outputs] == [1 + i % 30 for i in range(32)]


def test_a_search_and_documents_in_one_batch_keep_their_own_prompt():
    model = _text_model()
    model.query_prompt_name = {"s2s": "query"}
    seen = {}

    def encode(texts, normalize_embeddings, batch_size, prompt_name=None):
        seen.update(dict.fromkeys(texts, prompt_name))
        return np.array([[len(text)] for text in texts], dtype=np.float32)

    model.model.encode = encode
    texts = [
        {"text": "7777", "task": "s2s"},
        {"text": "1"},
        {"text": "333", "args": {}},
        {"text": "22", "task": "s2s"},
    ]
    outputs = model.predict([PredictionInput(data=d, file=None) for d in texts])
    assert [int(deserialize_array(o)[0][0]) for o in outputs] == [4, 1, 3, 2]
    assert seen == {"7777": "query", "1": None, "333": None, "22": "query"}


def test_text_embeddings_report_the_length_the_model_pads_to():
    model = _text_model()
    inputs = [
        PredictionInput(data={"text": "1" * 10}, file=None),
        PredictionInput(data={"text": "1" * 400}, file=None),
        PredictionInput(data=None, file=b"x"),
    ]
    assert model.processed_tokens(inputs) == [12, 40, None]


class _Batch(dict):
    def to(self, _device):
        return self


class _Clap:
    def __init__(self):
        self.calls: list[int] = []

    def get_text_features(self, rows):
        _allocate(self.calls, len(rows))
        return rows

    get_audio_features = get_text_features


@pytest.mark.parametrize("kind", ["text", "audio"])
def test_clap_halves_and_keeps_input_order(kind, monkeypatch):
    model = clap.ClapModel("unused")
    model.model, model.device = _Clap(), "cpu"
    model.load = lambda: None
    model.tokenizer = lambda texts, **_: _Batch(
        rows=torch.tensor([[float(t)] for t in texts])
    )
    model.preprocess = lambda audios, **_: _Batch(
        rows=torch.tensor([[float(a[0])] for a in audios])
    )
    inputs = [
        PredictionInput(data={"text": str(i)}, file=None)
        if kind == "text"
        else PredictionInput(
            data=None, file=serialize_array(np.array([i], dtype=np.float32))
        )
        for i in range(20)
    ]
    outputs = [deserialize_array(o) for o in model.predict(inputs)]
    assert model.model.calls == [20, 10, 5, 5, 5, 5]
    assert [int(o[0]) for o in outputs] == list(range(20))


def test_every_model_with_a_memory_price_shrinks_on_oom():
    """A model priced per item, token or pixel gets batches sized by an
    estimate, so its implementation needs the halving loop."""
    from inferio.impl import (
        clip,
        dotsocr,
        eocr,
        florence2,
        nemotron_embed_vl,
        ocr,
        qwen3_vl,
        wd_tagger,
    )

    implementations = {
        module.IMPL_CLASS.name(): module
        for module in (
            clap, clip, dotsocr, eocr, florence2,
            nemotron_embed_vl, ocr, qwen3_vl, st, wd_tagger,
        )
    }
    registry = Path(__file__).resolve().parents[3] / "inferio/config/inference.toml"
    priced = set()
    for group in tomllib.loads(registry.read_text())["group"].values():
        for row in group["inference_ids"].values():
            cost = {
                **group.get("metadata", {}).get("cost", {}),
                **row.get("metadata", {}).get("cost", {}),
            }
            if cost.get("unit", "none") != "none":
                priced.add(
                    row.get("config", {}).get("impl_class")
                    or group["config"]["impl_class"]
                )
    assert priced
    for name in sorted(priced):
        source = inspect.getsource(implementations[name])
        assert "run_with_oom_retry(" in source, name


def test_pricing_a_window_spares_predict_the_token_count():
    model = _text_model()
    counted: list[list[str]] = []
    tokenizer = model.model.tokenizer
    model.model.tokenizer = lambda texts, **kw: (
        counted.append(list(texts)) or tokenizer(texts, **kw)
    )
    inputs = _texts(4)
    model.processed_tokens(inputs)
    model.predict(inputs)
    assert len(counted) == 1
