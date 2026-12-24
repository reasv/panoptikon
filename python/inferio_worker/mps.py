"""List a mask's positions on the CPU for models on the Mac GPU (MPS).

On PyTorch 2.7.1, `nonzero` on MPS sometimes returns wrong positions while
another process uses the GPU. `x[mask]` and `masked_scatter` use it, and
vision-language models place their image features with them, so an embedding
could come out wrong without an error. 2.16 did not show the fault.
"""

from __future__ import annotations

import logging
import warnings
from typing import Any

logger = logging.getLogger(__name__)

# Keeps the registration alive.
_library: Any = None


def _nonzero_on_cpu(mask: Any) -> Any:
    return mask.cpu().nonzero().to(mask.device)


def use_cpu_nonzero(torch: Any) -> None:
    """Replace MPS `nonzero` in this process, once."""
    global _library
    if _library is not None:
        return
    library = torch.library.Library("aten", "IMPL")
    with warnings.catch_warnings():
        # PyTorch warns that its own kernel is being replaced.
        warnings.simplefilter("ignore")
        library.impl("nonzero", _nonzero_on_cpu, "MPS")
    _library = library
    logger.debug("MPS nonzero runs on the CPU in this process")
