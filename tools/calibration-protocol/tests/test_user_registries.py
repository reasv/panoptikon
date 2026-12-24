"""A user registry that redefines a shipped id keeps the shipped model.

A redefinition replaces the id's config and metadata wholesale, so a pin
override must restate every shipped key; one that drifts measures other
weights, or another seed, under the shipped id.
"""

from __future__ import annotations

import tomllib
from pathlib import Path

CONFIG = Path(__file__).resolve().parents[1] / "config"
SHIPPED = CONFIG.parents[2] / "python" / "inferio" / "config" / "inference.toml"
# The pin, and display text that does not change the model.
PIN_KEYS = {"devices", "description", "link"}


def _flat(table: dict, prefix: str = "") -> dict:
    out = {}
    for key, value in table.items():
        if isinstance(value, dict):
            out.update(_flat(value, f"{prefix}{key}."))
        else:
            out[f"{prefix}{key}"] = value
    return out


def test_every_clip_pin_restates_the_shipped_entry():
    shipped = tomllib.loads(SHIPPED.read_text())["group"]["clip"]["inference_ids"]
    seen = 0
    for path in sorted(CONFIG.glob("registry-*/*.toml")):
        ids = tomllib.loads(path.read_text()).get("group", {}).get(
            "clip", {}).get("inference_ids", {})
        for name, entry in ids.items():
            seen += 1
            want = {k: v for k, v in _flat(shipped[name]).items()
                    if k.split(".")[-1] not in PIN_KEYS}
            got = {k: v for k, v in _flat(entry).items()
                   if k.split(".")[-1] not in PIN_KEYS}
            assert got == want, f"{path.name}: clip/{name}"
    assert seen == 4
