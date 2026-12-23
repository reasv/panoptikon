"""Test fixture impl that kills its own process when told to.

An input with data `{"die": true}` makes the worker sleep briefly and then
`os._exit(7)` — a hard death bypassing all cleanup, so the parent sees the
process vanish with a request pending. `{"die": "abort"}` ends it with
`os.abort()`, as a fault in native code does. Any other input sleeps ~1s and
echoes. The timings make the multi-replica death test deterministic: the
poison request holds one replica for 200ms (long enough for the normal
requests to be queued/dispatched on the other replica) and the normal
predict is slow enough (1s) to still be in flight when the death is
detected.

`{"die_alone": true}` exits with status 8 for a single input. In a larger batch
it sleeps ~1s and raises ValueError, leaving the worker alive.
"""

import os
import time


class DieOnFlagModel:
    def __init__(self, **config):
        self.config = config

    @classmethod
    def name(cls) -> str:
        return "dieflag_test"

    def load(self) -> None:
        pass

    def predict(self, inputs):
        for inp in inputs:
            if isinstance(inp.data, dict) and inp.data.get("die"):
                time.sleep(0.2)
                if inp.data["die"] == "abort":
                    os.abort()
                os._exit(7)
        die_alone = any(
            isinstance(inp.data, dict) and inp.data.get("die_alone") for inp in inputs
        )
        if die_alone and len(inputs) == 1:
            time.sleep(0.2)
            os._exit(8)
        time.sleep(1.0)
        if die_alone:
            raise ValueError("die_alone in a batch of several inputs")
        return [{"echo": inp.data} for inp in inputs]

    def unload(self) -> None:
        pass


IMPL_CLASS = DieOnFlagModel
