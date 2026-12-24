"""Keeps large-vocabulary tokenizers loadable without the Hugging Face Hub.

The pinned transformers (4.57.3) asks the Hub whether every fast tokenizer
with more than 100k tokens loaded by hub id descends from a Mistral model
(`PreTrainedTokenizerBase._patch_mistral_regex`, through
`huggingface_hub.model_info`). That lookup has no offline fallback, so with
`HF_HUB_OFFLINE=1`, or with no network, loading Qwen3-VL, stella 1.5B,
Nemotron, SigLIP2 or dots.ocr from a complete local cache raises.

`allow_offline_tokenizer_loads()` makes an unreachable Hub mean "not a
Mistral model", which is what the lookup answers online for every shipped
model. Only the errors of a Hub that cannot be reached are absorbed; any other
failure, an HTTP error from a reachable Hub included, propagates, and a lookup
that succeeds behaves exactly as before. Impls that load tokenizers call it in
`load()` after their own transformers imports; it imports nothing itself.
"""

import functools
import logging
import sys

_MARKER = "_panoptikon_offline_guard"

logger = logging.getLogger(__name__)


def _unreachable_hub_errors() -> tuple:
    """The exceptions `model_info` raises when the Hub cannot be reached."""
    from huggingface_hub.errors import OfflineModeIsEnabled

    errors = [OfflineModeIsEnabled]
    try:
        import requests

        errors += [requests.exceptions.ConnectionError, requests.exceptions.Timeout]
    except ImportError:  # pragma: no cover - huggingface_hub < 1.0 needs it
        pass
    try:  # huggingface_hub >= 1.0 talks to the Hub through httpx
        import httpx

        errors += [httpx.TransportError]
    except ImportError:
        pass
    return tuple(errors)


def allow_offline_tokenizer_loads() -> None:
    """Idempotent. A no-op on a transformers release without the lookup, and
    until transformers' tokenizer base is imported."""
    base = sys.modules.get("transformers.tokenization_utils_base")
    if base is None:
        logger.debug("transformers tokenizers not imported, no guard installed")
        return
    guard(base.PreTrainedTokenizerBase)


def guard(cls) -> None:
    raw = cls.__dict__.get("_patch_mistral_regex")
    if not isinstance(raw, classmethod) or getattr(raw.__func__, _MARKER, False):
        return
    original = raw.__func__
    unreachable = _unreachable_hub_errors()

    @functools.wraps(original)
    def guarded(klass, tokenizer, *args, **kwargs):
        try:
            return original(klass, tokenizer, *args, **kwargs)
        # The lookup runs before any change to the tokenizer, and the file
        # reads after it never raise connection errors.
        except unreachable as err:
            logger.debug("Hub unreachable, tokenizer regex check skipped: %s", err)
            return tokenizer

    setattr(guarded, _MARKER, True)
    cls._patch_mistral_regex = classmethod(guarded)
