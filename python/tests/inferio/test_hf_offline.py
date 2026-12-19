"""A large-vocabulary tokenizer in a complete local cache loads by hub id
with the Hub unreachable (inferio.hf_offline), and nothing else changes."""

import subprocess
import sys
import textwrap
from pathlib import Path
from types import SimpleNamespace

import pytest

PYTHON_ROOT = Path(__file__).resolve().parents[2]
REPO = "acme/big-vocab"

# Writes a fast tokenizer with more than 100k tokens and a pre-tokenizer
# (what triggers transformers' Hub lookup) as a cached snapshot of REPO.
WRITE_CACHE = textwrap.dedent(
    """
    def write_cache(root):
        import json
        from tokenizers import Tokenizer, models, pre_tokenizers
        vocab = {f"t{i}": i for i in range(100_005)}
        vocab["[UNK]"] = len(vocab)
        tok = Tokenizer(models.WordLevel(vocab, unk_token="[UNK]"))
        tok.pre_tokenizer = pre_tokenizers.Whitespace()
        repo = root / "models--acme--big-vocab"
        snap = repo / "snapshots" / ("0" * 40)
        snap.mkdir(parents=True)
        tok.save(str(snap / "tokenizer.json"))
        (snap / "tokenizer_config.json").write_text(json.dumps(
            {"tokenizer_class": "PreTrainedTokenizerFast", "unk_token": "[UNK]"}))
        (snap / "config.json").write_text(json.dumps({"model_type": "bert"}))
        (repo / "refs").mkdir()
        (repo / "refs" / "main").write_text("0" * 40)
    """
)

# The real offline mode: HF_HUB_OFFLINE is read when huggingface_hub is
# imported, so this runs in a fresh interpreter. argv[1]: "guard" or "never".
SCRIPT = WRITE_CACHE + textwrap.dedent(
    """
    import os, pathlib, sys, tempfile
    root = pathlib.Path(tempfile.mkdtemp())
    os.environ["HF_HUB_CACHE"] = str(root)
    write_cache(root)
    from transformers import AutoTokenizer
    if sys.argv[1] == "guard":  # where the impls call it: after the import
        from inferio.hf_offline import allow_offline_tokenizer_loads
        allow_offline_tokenizer_loads()
    t = AutoTokenizer.from_pretrained("acme/big-vocab")
    print(t("t1 t2")["input_ids"])
    """
)


def _load_offline(mode: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, "-c", SCRIPT, mode],
        cwd=PYTHON_ROOT,
        env={"PATH": "", "PYTHONPATH": str(PYTHON_ROOT), "HF_HUB_OFFLINE": "1"},
        capture_output=True,
        text=True,
        timeout=300,
    )


def test_large_vocab_tokenizer_loads_offline():
    result = _load_offline("guard")
    assert result.returncode == 0, result.stderr[-2000:]
    assert result.stdout.strip() == "[1, 2]"


def test_the_unguarded_load_fails_offline():
    # The control: without the guard this transformers release raises, so
    # the test above exercises the lookup. A release that dropped it passes.
    result = _load_offline("never")
    if result.returncode == 0:
        pytest.skip("this transformers release does not ask the Hub")
    assert "OfflineModeIsEnabled" in result.stderr


# In process: the same cache read with local_files_only, and the Hub lookup
# replaced, so each test picks what the Hub answers.


@pytest.fixture(scope="module")
def cache(tmp_path_factory):
    namespace: dict = {}
    exec(WRITE_CACHE, namespace)
    root = tmp_path_factory.mktemp("hub")
    namespace["write_cache"](root)
    return root


@pytest.fixture
def unguarded(monkeypatch):
    """The lookup as transformers ships it, whatever an impl load earlier in
    this process installed; restored after the test."""
    from transformers.tokenization_utils_base import PreTrainedTokenizerBase

    raw = PreTrainedTokenizerBase.__dict__["_patch_mistral_regex"]
    original = getattr(raw.__func__, "__wrapped__", raw.__func__)
    monkeypatch.setattr(
        PreTrainedTokenizerBase, "_patch_mistral_regex", classmethod(original)
    )


@pytest.fixture
def guarded(unguarded):
    from inferio.hf_offline import allow_offline_tokenizer_loads

    allow_offline_tokenizer_loads()


@pytest.fixture
def hub(monkeypatch):
    """Sets what `huggingface_hub.model_info` answers; records the calls."""
    import huggingface_hub

    calls = []

    def answer(outcome):
        def model_info(repo_id, *args, **kwargs):
            calls.append(repo_id)
            if isinstance(outcome, BaseException):
                raise outcome
            return outcome

        monkeypatch.setattr(huggingface_hub, "model_info", model_info)
        return calls

    return answer


def _load(cache):
    from transformers import AutoTokenizer

    return AutoTokenizer.from_pretrained(
        REPO, cache_dir=str(cache), local_files_only=True
    )


def _unreachable():
    import requests
    from huggingface_hub.errors import OfflineModeIsEnabled

    errors = [
        OfflineModeIsEnabled("offline"),
        requests.exceptions.ConnectionError("refused"),
        requests.exceptions.ReadTimeout("timed out"),
    ]
    try:
        import httpx

        errors.append(httpx.ConnectError("refused"))
    except ImportError:
        pass
    return errors


@pytest.mark.parametrize("error", _unreachable(), ids=lambda e: type(e).__name__)
def test_an_unreachable_hub_reads_as_not_mistral(cache, guarded, hub, error):
    calls = hub(error)
    tokenizer = _load(cache)
    assert calls == [REPO]
    assert tokenizer("t1 t2")["input_ids"] == [1, 2]
    assert not hasattr(tokenizer, "fix_mistral_regex")


@pytest.mark.parametrize("error", _unreachable(), ids=lambda e: type(e).__name__)
def test_without_the_guard_an_unreachable_hub_fails_the_load(
    cache, unguarded, hub, error
):
    hub(error)
    with pytest.raises(type(error)):
        _load(cache)


def _other_errors():
    from huggingface_hub.errors import HfHubHTTPError, RepositoryNotFoundError

    return [
        ValueError("bad id"),
        PermissionError("cache not readable"),
        RepositoryNotFoundError("404"),
        HfHubHTTPError("500"),
    ]


@pytest.mark.parametrize("error", _other_errors(), ids=lambda e: type(e).__name__)
def test_other_errors_still_propagate(cache, guarded, hub, error):
    hub(error)
    with pytest.raises(type(error)):
        _load(cache)


@pytest.mark.parametrize("guard", [False, True], ids=["unguarded", "guarded"])
def test_a_reachable_hub_keeps_its_answer(cache, request, hub, guard):
    request.getfixturevalue("guarded" if guard else "unguarded")
    calls = hub(SimpleNamespace(tags=["base_model:finetune:mistralai/Mistral-7B"]))
    mistral = _load(cache)
    assert calls == [REPO]
    # transformers' own marking of an unfixed Mistral-derived tokenizer.
    assert mistral.fix_mistral_regex is False

    hub(SimpleNamespace(tags=["license:mit"]))
    plain = _load(cache)
    assert not hasattr(plain, "fix_mistral_regex")


def test_the_guard_wraps_once(guarded):
    from inferio.hf_offline import allow_offline_tokenizer_loads
    from transformers.tokenization_utils_base import PreTrainedTokenizerBase

    first = PreTrainedTokenizerBase.__dict__["_patch_mistral_regex"].__func__
    allow_offline_tokenizer_loads()
    again = PreTrainedTokenizerBase.__dict__["_patch_mistral_regex"].__func__
    assert again is first
    assert not hasattr(first.__wrapped__, "__wrapped__")


def test_the_guard_imports_nothing():
    # Mocked-module tests call load() without transformers; the guard must not
    # pull it in.
    script = (
        "import sys\n"
        "from inferio.hf_offline import allow_offline_tokenizer_loads\n"
        "allow_offline_tokenizer_loads()\n"
        "print(sorted(m for m in sys.modules if m.split('.')[0] in "
        "('transformers', 'torch', 'huggingface_hub', 'safetensors')))\n"
    )
    result = subprocess.run(
        [sys.executable, "-c", script],
        cwd=PYTHON_ROOT,
        env={"PATH": "", "PYTHONPATH": str(PYTHON_ROOT)},
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert result.returncode == 0, result.stderr[-2000:]
    assert result.stdout.strip() == "[]"
