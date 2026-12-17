"""Test `inferio_worker.sdpa` with fake device state and CPU tensors."""

from __future__ import annotations

import contextlib
import inspect
import sys
import types

import pytest

from inferio_worker import sdpa

torch = pytest.importorskip("torch")
transformers_sdpa = pytest.importorskip(sdpa.SDPA_MODULE)


def _fake_torch(initialized: bool = True, reserved: tuple = (0, 4096)):
    """A torch whose CUDA side is initialised or not and whose allocator holds
    `reserved[i]` bytes on device i; `cuda.current` tracks `cuda.device`."""
    cuda = types.SimpleNamespace(current=0)

    @contextlib.contextmanager
    def device(index):
        previous, cuda.current = cuda.current, index
        try:
            yield
        finally:
            cuda.current = previous

    cuda.is_initialized = lambda: initialized
    cuda.device_count = lambda: len(reserved)
    cuda.memory_reserved = lambda index: reserved[index]
    cuda.device = device
    return types.SimpleNamespace(
        __version__="2.7.1",
        device=lambda kind, index: f"{kind}:{index}",
        cuda=cuda,
        **{name: getattr(torch, name) for name in sdpa.TEST_DTYPES},
    )


def _key(name: str, device: str = "cuda:1") -> types.SimpleNamespace:
    return types.SimpleNamespace(dtype=getattr(torch, name), device=device)


@pytest.fixture
def fake_worker(monkeypatch: pytest.MonkeyPatch):
    """Fresh check state, a stand-in transformers module whose own answer is
    "GQA when unmasked, except in float64", a fake torch with the model's
    memory on cuda:1, and a GQA test call that records the device it was
    given, the current device and the dtype's name, and answers
    `answers[name]` (True when absent)."""

    def original(attention_mask, key):
        return attention_mask is None and key.dtype is not torch.float64

    module = types.SimpleNamespace(use_gqa_in_sdpa=original)
    fake = _fake_torch()
    state = types.SimpleNamespace(
        module=module, original=original, calls=[], answers={}, torch=fake
    )

    def test_call(torch_module, device, dtype):
        name = str(dtype).removeprefix("torch.")
        state.calls.append((device, torch_module.cuda.current, name))
        return state.answers.get(name, True)

    monkeypatch.setattr(sdpa, "_fused_gqa", {})
    monkeypatch.setattr(sdpa, "_transformers_use_gqa", None)
    monkeypatch.setattr(sdpa, "fused_kernel_accepts_gqa", test_call)
    monkeypatch.setitem(sys.modules, sdpa.SDPA_MODULE, module)
    monkeypatch.setitem(sys.modules, "torch", fake)
    return state


def test_only_a_dtype_without_a_fused_gqa_kernel_expands_the_kv_heads(
    fake_worker,
) -> None:
    """fp32 has no fused GQA kernel: its keys are expanded; fp16, bf16 and
    float64 keep transformers' own answer, masked calls included."""
    fake_worker.answers = {"float32": False}
    assert sdpa.expand_kv_heads_without_fused_gqa() == {
        "float16": sdpa.FUSED,
        "bfloat16": sdpa.FUSED,
        "float32": sdpa.EXPANDED,
    }
    use_gqa = fake_worker.module.use_gqa_in_sdpa
    assert use_gqa is sdpa._use_gqa_in_sdpa
    assert use_gqa(None, _key("float32")) is False
    assert use_gqa(None, _key("float16")) is True
    assert use_gqa(None, _key("bfloat16")) is True
    assert use_gqa("mask", _key("float16")) is False
    assert use_gqa(None, _key("float64")) is False


def test_every_dtype_without_a_fused_gqa_kernel_expands_the_kv_heads(
    fake_worker,
) -> None:
    fake_worker.answers = dict.fromkeys(sdpa.TEST_DTYPES, False)
    sdpa.expand_kv_heads_without_fused_gqa()
    use_gqa = fake_worker.module.use_gqa_in_sdpa
    assert [use_gqa(None, _key(name)) for name in sdpa.TEST_DTYPES] == [False] * 3


def test_a_fused_gqa_kernel_in_every_dtype_leaves_transformers_untouched(
    fake_worker,
) -> None:
    sdpa.expand_kv_heads_without_fused_gqa()
    dtypes = [dtype for _, _, dtype in fake_worker.calls]
    assert dtypes == ["float16", "bfloat16", "float32"]
    assert fake_worker.module.use_gqa_in_sdpa is fake_worker.original


def test_the_call_runs_on_the_device_holding_the_model(fake_worker) -> None:
    """Memory only on cuda:1: the calls get cuda:1 and run with it current."""
    sdpa.expand_kv_heads_without_fused_gqa()
    assert {call[:2] for call in fake_worker.calls} == {("cuda:1", 1)}
    assert fake_worker.torch.cuda.current == 0


def test_no_cuda_memory_means_no_call(
    fake_worker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """CUDA initialised by a device query, model on the CPU: no call, which
    would create a context."""
    monkeypatch.setitem(sys.modules, "torch", _fake_torch(reserved=(0, 0)))
    fake_worker.answers = {"float16": False}
    assert sdpa.expand_kv_heads_without_fused_gqa() == sdpa.NOT_APPLICABLE
    assert fake_worker.calls == []
    assert fake_worker.module.use_gqa_in_sdpa is fake_worker.original


def test_uninitialised_cuda_means_no_call(
    fake_worker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """CPU and MPS workers, and a load that never touched CUDA."""
    monkeypatch.setitem(sys.modules, "torch", _fake_torch(initialized=False))
    fake_worker.answers = {"float16": False}
    assert sdpa.expand_kv_heads_without_fused_gqa() == sdpa.NOT_APPLICABLE
    assert fake_worker.calls == []
    assert fake_worker.module.use_gqa_in_sdpa is fake_worker.original


def test_without_transformers_there_is_nothing_to_check(
    fake_worker, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.delitem(sys.modules, sdpa.SDPA_MODULE)
    assert sdpa.expand_kv_heads_without_fused_gqa() == sdpa.NOT_APPLICABLE
    assert fake_worker.calls == []


def test_failed_probe_expands_once_and_only_on_its_device(
    fake_worker, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    fake_worker.answers = {"bfloat16": False}
    record = sdpa.expand_kv_heads_without_fused_gqa()
    assert record["bfloat16"] == sdpa.EXPANDED
    assert "probe failed for bfloat16 on cuda:1" in caplog.text
    use_gqa = fake_worker.module.use_gqa_in_sdpa
    assert use_gqa(None, _key("bfloat16")) is False
    assert use_gqa(None, _key("float16")) is True

    fake_worker.calls.clear()
    assert sdpa.expand_kv_heads_without_fused_gqa() == record
    assert fake_worker.calls == []

    # A second device requires fresh probes without wrapping the hook again.
    monkeypatch.setitem(sys.modules, "torch", _fake_torch(reserved=(4096, 0)))
    fake_worker.answers = {"float16": False}
    assert sdpa.expand_kv_heads_without_fused_gqa()["float16"] == sdpa.EXPANDED
    assert use_gqa(None, _key("float16", "cuda:0")) is False
    assert use_gqa(None, _key("bfloat16", "cuda:0")) is True
    assert use_gqa(None, _key("bfloat16")) is False


def test_inconclusive_probe_expands_until_a_later_load_confirms_support(fake_worker):
    fake_worker.answers = {"bfloat16": None, "float32": False}
    assert sdpa.expand_kv_heads_without_fused_gqa()["bfloat16"] == sdpa.EXPANDED
    use_gqa = fake_worker.module.use_gqa_in_sdpa
    assert not use_gqa(None, _key("bfloat16"))

    fake_worker.calls.clear()
    fake_worker.answers.clear()
    assert sdpa.expand_kv_heads_without_fused_gqa()["bfloat16"] == sdpa.FUSED
    assert fake_worker.calls == [("cuda:1", 1, "bfloat16")]
    assert use_gqa(None, _key("bfloat16"))
    assert not use_gqa(None, _key("float32"))


def test_the_check_never_raises(
    fake_worker, monkeypatch: pytest.MonkeyPatch
) -> None:
    """An unexpected error, from the test call or from a torch without the
    expected attributes, leaves transformers untouched."""

    def broken(torch_module, device, dtype):
        raise KeyError("unexpected")

    monkeypatch.setattr(sdpa, "fused_kernel_accepts_gqa", broken)
    assert sdpa.expand_kv_heads_without_fused_gqa() == sdpa.CHECK_FAILED
    assert fake_worker.module.use_gqa_in_sdpa is fake_worker.original

    monkeypatch.setitem(sys.modules, "torch", types.SimpleNamespace())
    assert sdpa.expand_kv_heads_without_fused_gqa() == sdpa.CHECK_FAILED
    assert fake_worker.module.use_gqa_in_sdpa is fake_worker.original


def test_the_test_call_answers_by_its_outcome(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Both kernel rejection and allocation failure trigger expansion."""
    cpu = torch.device("cpu")

    # CPU kernels can accept GQA on torch 2.11. Exercise the missing-kernel
    # path independently of which kernels the test machine happens to have.
    backends = []

    def no_kernel(*args, **kwargs):
        backends.append(
            (
                torch.backends.cuda.math_sdp_enabled(),
                torch.backends.cuda.flash_sdp_enabled(),
                torch.backends.cuda.mem_efficient_sdp_enabled(),
            )
        )
        raise RuntimeError("No available kernel. Aborting execution.")

    monkeypatch.setattr(torch.nn.functional, "scaled_dot_product_attention", no_kernel)
    assert sdpa.fused_kernel_accepts_gqa(torch, cpu, torch.float16) is False
    assert backends == [(False, True, True)]

    seen: list = []

    def runs(query, key, value, **kwargs):
        seen.append((query.dtype, query.shape, key.shape, key.dtype, kwargs))

    monkeypatch.setattr(torch.nn.functional, "scaled_dot_product_attention", runs)
    assert sdpa.fused_kernel_accepts_gqa(torch, cpu, torch.float32) is True
    assert seen == [
        (
            torch.float32,
            (1, 2, 16, 128),
            (1, 1, 16, 128),
            torch.float32,
            {"is_causal": True, "enable_gqa": True},
        )
    ]

    def out_of_memory(*args, **kwargs):
        raise torch.OutOfMemoryError("CUDA out of memory")

    monkeypatch.setattr(
        torch.nn.functional, "scaled_dot_product_attention", out_of_memory
    )
    assert sdpa.fused_kernel_accepts_gqa(torch, cpu, torch.float16) is None


def test_transformers_still_decides_gqa_through_the_patched_name() -> None:
    """transformers is pinned exactly; this fails when the function the patch
    replaces is renamed, changes signature, or stops being looked up as a
    module global by `sdpa_attention_forward`."""
    params = list(inspect.signature(transformers_sdpa.use_gqa_in_sdpa).parameters)
    assert params == ["attention_mask", "key"]
    code = transformers_sdpa.sdpa_attention_forward.__code__
    assert "use_gqa_in_sdpa" in code.co_names


def test_the_patch_expands_the_kv_heads_of_a_dtype_without_a_kernel_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """With the patch and fp32 without a fused GQA kernel, an unmasked fp32
    GQA call reaches SDPA with the KV heads repeated to the query head count
    and without `enable_gqa`; an fp16 call keeps `enable_gqa`."""
    seen: list = []

    def capture(query, key, value, **kwargs):
        seen.append((key.shape[1], kwargs.get("enable_gqa")))
        return torch.zeros_like(query)

    monkeypatch.setattr(torch.nn.functional, "scaled_dot_product_attention", capture)
    monkeypatch.setattr(
        sdpa, "_transformers_use_gqa", transformers_sdpa.use_gqa_in_sdpa
    )
    monkeypatch.setattr(
        sdpa, "_fused_gqa", {(torch.device("cpu"), torch.float32): False}
    )
    monkeypatch.setattr(transformers_sdpa, "use_gqa_in_sdpa", sdpa._use_gqa_in_sdpa)
    module = torch.nn.Module()
    module.num_key_value_groups = 4
    for dtype in (torch.float32, torch.float16):
        query = torch.zeros(1, 8, 16, 128, dtype=dtype)
        key = torch.zeros(1, 2, 16, 128, dtype=dtype)
        transformers_sdpa.sdpa_attention_forward(module, query, key, key, None)
    assert seen == [(8, None), (2, True)]
