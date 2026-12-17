"""Qwen3-VL embedding: load precision, device, and bf16 output conversion.

The embedder is replaced by a stand-in, so nothing is downloaded and no GPU
is needed: what is asserted is what the impl passes to it and what it makes
of the tensor it gets back.
"""

import sys
from types import SimpleNamespace
from unittest import mock

import pytest
import torch

from inferio.impl.qwen3_vl import Qwen3VLEmbeddingModel
from inferio.impl.utils import deserialize_array
from inferio.inferio_types import PredictionInput

DEPS = "inferio.impl.deps.qwen_3_vl_embedding"


def _load(device, cap=None, torch_dtype=None, embeddings=None, attention=None):
    """Load with a fake embedder on `device`; return (model, its kwargs)."""
    captured = {}

    class FakeEmbedder:
        def __init__(self, **kwargs):
            captured.update(kwargs)

        def process(self, payloads):
            return embeddings

    model = Qwen3VLEmbeddingModel(
        "fake/qwen", torch_dtype=torch_dtype, attn_implementation=attention
    )
    with mock.patch.dict(
        sys.modules, {DEPS: SimpleNamespace(Qwen3VLEmbedder=FakeEmbedder)}
    ), mock.patch(
        "inferio.impl.qwen3_vl.get_device", return_value=[device]
    ), mock.patch.object(torch.version, "hip", None), mock.patch.object(
        torch.cuda, "get_device_capability", return_value=cap
    ):
        model.load()
    return model, captured


class TestLoad:
    def test_bf16_on_ampere_or_newer(self):
        for cap in [(8, 0), (8, 6), (12, 0)]:
            _, kwargs = _load(torch.device("cuda"), cap=cap)
            assert kwargs["torch_dtype"] is torch.bfloat16

    def test_fp32_below_ampere(self):
        _, kwargs = _load(torch.device("cuda"), cap=(7, 5))
        assert kwargs["torch_dtype"] is torch.float32

    @pytest.mark.parametrize("kind", ["cpu", "mps"])
    def test_fp32_off_cuda(self, kind):
        _, kwargs = _load(torch.device(kind))
        assert kwargs["torch_dtype"] is torch.float32

    def test_the_configured_dtype_wins(self):
        _, kwargs = _load(
            torch.device("cuda"), cap=(12, 0), torch_dtype="float32"
        )
        assert kwargs["torch_dtype"] is torch.float32

    def test_an_empty_configured_dtype_counts_as_unset(self):
        _, kwargs = _load(torch.device("cuda"), cap=(12, 0), torch_dtype="")
        assert kwargs["torch_dtype"] is torch.bfloat16

    @pytest.mark.parametrize("name", ["cpu", "mps", "cuda:1"])
    def test_the_resolved_device_is_passed(self, name):
        _, kwargs = _load(torch.device(name), cap=(8, 6))
        assert kwargs["device"] == torch.device(name)


def test_bf16_embeddings_are_returned_as_float32():
    embeddings = torch.tensor(
        [[0.6, 0.8, 0.0], [0.0, -1.0, 0.25]], dtype=torch.bfloat16
    )
    model, _ = _load(torch.device("cpu"), embeddings=embeddings)

    out = model.predict(
        [
            PredictionInput(data={"text": "a"}, file=None),
            PredictionInput(data={"text": "b"}, file=None),
        ]
    )

    assert len(out) == 2
    for row, blob in zip(embeddings, out):
        arr = deserialize_array(blob)
        assert arr.dtype == "float32"
        assert arr.tolist() == row.float().tolist()


def test_the_embedder_normalizes_bf16_hidden_states_in_fp32():
    # The real vendored embedder with its model and processor stubbed out.
    from inferio.impl.deps.qwen_3_vl_embedding import Qwen3VLEmbedder

    hidden = torch.tensor(
        [[[31.0, -7.5, 0.125], [3.0, 4.0, 12.0], [0.0, 0.0, 0.0]],
         [[-2.5, 17.0, 9.0], [0.0, 0.0, 0.0], [0.0, 0.0, 0.0]]],
        dtype=torch.bfloat16,
    )
    mask = torch.tensor([[1, 1, 0], [1, 0, 0]])
    embedder = object.__new__(Qwen3VLEmbedder)
    embedder.default_instruction = "Represent the user's input."
    embedder.model = SimpleNamespace(device=torch.device("cpu"))
    embedder._preprocess_inputs = lambda conversations: {"attention_mask": mask}
    embedder.forward = lambda inputs: {
        "last_hidden_state": hidden,
        "attention_mask": inputs["attention_mask"],
    }

    out = embedder.process([{"text": "a"}, {"text": "b"}])

    pooled = torch.stack([hidden[0, 1], hidden[1, 0]]).float()
    assert out.dtype is torch.float32
    assert torch.equal(out, torch.nn.functional.normalize(pooled, dim=-1))


@pytest.mark.parametrize("kind,attention", [("mps", "sdpa"), ("mps", "eager"), ("cuda", "sdpa")])
def test_only_metal_sdpa_uses_the_sliced_backend(kind, attention):
    from transformers import AttentionInterface, AttentionMaskInterface
    from inferio.impl import qwen3_vl

    _, kwargs = _load(torch.device(kind), cap=(8, 6), attention=attention)
    name = kwargs["attn_implementation"]
    if (kind, attention) == ("mps", "sdpa"):
        assert AttentionInterface()[name] is qwen3_vl._sliced_sdpa
        assert AttentionMaskInterface()[name] is AttentionMaskInterface()["sdpa"]
    else:
        assert name == attention


@pytest.mark.parametrize("mode", ["causal", "padded", "vision"])
def test_query_slices_match_full_attention_and_bound_the_score_matrix(mode, monkeypatch):
    from transformers.integrations import sdpa_attention
    from inferio.impl import qwen3_vl

    # Two full slices and one last row. Text uses grouped keys and values.
    module = SimpleNamespace(is_causal=mode != "vision")
    heads = 4 if mode == "vision" else 2
    if mode != "vision":
        module.num_key_value_groups = 2
    rng = torch.Generator().manual_seed(7)
    query = torch.randn(2, 4, 9, 8, generator=rng)
    key, value = torch.randn(2, 2, heads, 9, 8, generator=rng)
    mask = None
    if mode == "padded":
        mask = torch.ones(2, 1, 9, 9, dtype=torch.bool).tril()
        mask[0, :, :, 5:] = False
    args = (module, query, key, value, mask)
    original = sdpa_attention.sdpa_attention_forward
    expected, _ = original(*args, scaling=0.2)
    monkeypatch.setattr(qwen3_vl, "_MAX_SCORES", 2 * 4 * 4 * 9)
    with mock.patch.object(sdpa_attention, "sdpa_attention_forward", wraps=original) as calls:
        actual, _ = qwen3_vl._sliced_sdpa(*args, scaling=0.2)
    assert [call.args[1].size(2) for call in calls.call_args_list] == [4, 4, 1]
    torch.testing.assert_close(actual, expected)
