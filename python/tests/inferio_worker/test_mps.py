"""Test `inferio_worker.mps`: masks on the Mac GPU are listed on the CPU."""

import pytest
from inferio_worker import memory, mps


@pytest.mark.parametrize("torch", [None, object()])
def test_a_load_replaces_nonzero_only_on_a_mac_gpu(monkeypatch, torch):
    calls = []
    monkeypatch.setattr(memory, "_torch_mps", lambda: torch)
    monkeypatch.setattr(memory, "pinned_device_missing", lambda: None)
    monkeypatch.setattr(mps, "use_cpu_nonzero", calls.append)
    memory.after_load(dict)
    assert calls == ([] if torch is None else [torch])


def test_masked_operations_reach_the_replacement(monkeypatch):
    torch = pytest.importorskip("torch")
    if not torch.backends.mps.is_available():
        pytest.skip("needs a Mac GPU")
    calls = []
    real = mps._nonzero_on_cpu
    monkeypatch.setattr(mps, "_library", None)
    monkeypatch.setattr(
        mps, "_nonzero_on_cpu", lambda mask: calls.append(1) or real(mask)
    )
    mps.use_cpu_nonzero(torch)
    x = torch.arange(6.0, device="mps").reshape(2, 3)
    mask = x > 2
    assert x[mask].cpu().tolist() == [3.0, 4.0, 5.0]
    assert len(calls) == 1
    filled = torch.zeros_like(x).masked_scatter(mask, torch.ones(3, device="mps"))
    assert filled.cpu().tolist() == [[0.0, 0.0, 0.0], [1.0, 1.0, 1.0]]
    assert len(calls) == 2
    y = torch.zeros_like(x)
    y[mask] = torch.tensor([7.0, 8.0, 9.0], device="mps")
    assert y.cpu().tolist() == [[0.0, 0.0, 0.0], [7.0, 8.0, 9.0]]
    assert len(calls) == 3
