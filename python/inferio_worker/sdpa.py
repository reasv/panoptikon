"""Keep grouped-query attention (GQA) off torch's math SDPA kernel.

transformers calls SDPA with `enable_gqa=True` (fewer KV heads than query
heads) whenever there is no attention mask. If fused GQA is unavailable, the math
kernel holds the full score matrix of every head. Unless the fused GQA probe
succeeds on the device in the key's dtype, have transformers expand the KV
heads (`repeat_kv`) first. This lets SDPA use fused kernels without GQA
support, including memory-efficient attention in fp32.
"""

from __future__ import annotations

import logging
import sys
import warnings
from typing import Any

logger = logging.getLogger(__name__)

# The transformers module whose `use_gqa_in_sdpa` decides between passing
# `enable_gqa=True` and expanding the KV heads; `sdpa_attention_forward` looks
# the name up in this module's globals on every call.
SDPA_MODULE = "transformers.integrations.sdpa_attention"

# The dtypes tested after a load: those the models run attention in.
TEST_DTYPES = ("float16", "bfloat16", "float32")

# What a dtype's test call decided, in the record
# `expand_kv_heads_without_fused_gqa` returns.
FUSED = "fused"  # a fused kernel takes GQA; transformers' answer stands
EXPANDED = "expanded"  # the probe failed, so expand the KV heads
CHECK_FAILED = "check failed"  # the check itself could not run
# Returned instead of a record: no transformers, or the model is not on a GPU.
NOT_APPLICABLE = "not applicable"

# None means the probe was inconclusive. Use expansion for this load and
# try again on the next one. A known kernel rejection stays cached.
_fused_gqa: dict[tuple[Any, Any], bool | None] = {}
_transformers_use_gqa: Any = None


def _use_gqa_in_sdpa(attention_mask: Any, key: Any) -> bool:
    """Keep transformers' decision except for device/dtype pairs that failed."""
    return _transformers_use_gqa(attention_mask, key) and (
        _fused_gqa.get((key.device, key.dtype), True) is True
    )


def fused_kernel_accepts_gqa(torch: Any, device: Any, dtype: Any) -> bool | None:
    """Only a successful fused call establishes support. A failed allocation
    says nothing about kernel support, so it leaves the answer undecided.
    """
    try:
        from torch.nn.attention import SDPBackend, sdpa_kernel

        query = torch.zeros(1, 2, 16, 128, dtype=dtype, device=device)
        key = torch.zeros(1, 1, 16, 128, dtype=dtype, device=device)
        with warnings.catch_warnings():
            # A rejected kernel is reported through warnings before the raise.
            warnings.simplefilter("ignore")
            with sdpa_kernel(
                [SDPBackend.FLASH_ATTENTION, SDPBackend.EFFICIENT_ATTENTION]
            ):
                torch.nn.functional.scaled_dot_product_attention(
                    query, key, key, is_causal=True, enable_gqa=True
                )
        return True
    except Exception as e:
        logger.debug("Fused GQA probe in %s on %s failed: %s", dtype, device, e)
        return False if "No available kernel" in str(e) else None


def _model_device_index(torch: Any) -> int | None:
    """The lowest CUDA device on which this process's allocator holds memory,
    or None. Reads allocator statistics only, so it creates no context.
    """
    for index in range(torch.cuda.device_count()):
        if torch.cuda.memory_reserved(index) > 0:
            return index
    return None


def expand_kv_heads_without_fused_gqa() -> dict[str, str] | str:
    """Probe undecided dtypes on the model's CUDA/HIP device after loading.
    Return the decisions, NOT_APPLICABLE if no check is needed, or CHECK_FAILED
    on a setup error. Never creates a context or raises.
    """
    global _transformers_use_gqa
    try:
        torch = sys.modules.get("torch")
        sdpa = sys.modules.get(SDPA_MODULE)
        if torch is None or sdpa is None:
            return NOT_APPLICABLE
        if not torch.cuda.is_initialized():
            return NOT_APPLICABLE
        # Initialised alone does not mean the model is on a GPU: loading a
        # model onto the CPU may still have queried the devices.
        index = _model_device_index(torch)
        if index is None:
            return NOT_APPLICABLE
        device = torch.device("cuda", index)
        dtypes = {name: getattr(torch, name) for name in TEST_DTYPES}
        pending = [
            dtype for dtype in dtypes.values() if _fused_gqa.get((device, dtype)) is None
        ]
        if pending:
            # Kernel selection reads the current device's properties.
            with torch.cuda.device(index):
                results = {
                    (device, dtype): fused_kernel_accepts_gqa(torch, device, dtype)
                    for dtype in pending
                }
            expanded = {
                dtype for (_, dtype), supported in results.items() if not supported
            }
            if expanded and sdpa.use_gqa_in_sdpa is not _use_gqa_in_sdpa:
                _transformers_use_gqa = sdpa.use_gqa_in_sdpa
                sdpa.use_gqa_in_sdpa = _use_gqa_in_sdpa
            _fused_gqa.update(results)
            if expanded:
                # fp32 alone is common because flash attention lacks fp32.
                level = (
                    logging.DEBUG if expanded == {torch.float32} else logging.WARNING
                )
                logger.log(
                    level,
                    "PyTorch %s fused GQA probe failed for %s on %s; "
                    "such calls expand their key/value heads first",
                    torch.__version__,
                    ", ".join(
                        name for name, dtype in dtypes.items() if dtype in expanded
                    ),
                    device,
                )
        return {
            name: FUSED if _fused_gqa[device, dtype] else EXPANDED
            for name, dtype in dtypes.items()
        }
    except Exception as e:
        logger.warning("GQA attention check failed: %s", e, exc_info=True)
        return CHECK_FAILED
