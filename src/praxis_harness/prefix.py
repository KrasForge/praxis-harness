"""Prompt-cache invariance: canonical bytes and a fail-closed append-only prefix guard."""

import hashlib
import json
from typing import Any


def canonical(value: Any) -> bytes:
    """One byte representation per value: sorted keys, no whitespace, UTF-8."""
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()


def _without_cache_markers(value: Any) -> Any:
    # Cache breakpoints move to the newest message each turn; they mark the prefix, not change it.
    if isinstance(value, dict):
        return {k: _without_cache_markers(v) for k, v in value.items() if k != "cache_control"}
    if isinstance(value, list):
        return [_without_cache_markers(v) for v in value]
    return value


class PrefixMutation(RuntimeError):
    def __init__(self, where: str):
        self.where = where
        super().__init__(f"prompt prefix mutated: {where}")


class PrefixGuard:
    """Asserts every request extends the previous one without changing a byte before it.

    The frozen head (system constitution and fixed tool schemas, as the provider encodes them)
    is hashed on turn 1 as ``prefix_sha256``; every later turn must reproduce it exactly. The
    encoded message list of each turn must start with the previous turn's message list.
    """

    def __init__(self) -> None:
        self.prefix_sha256: str | None = None
        self._messages: list[bytes] = []

    def check(self, head: Any, messages: list[Any]) -> None:
        digest = hashlib.sha256(canonical(_without_cache_markers(head))).hexdigest()
        if self.prefix_sha256 is None:
            self.prefix_sha256 = digest
        elif digest != self.prefix_sha256:
            raise PrefixMutation("head")
        encoded = [canonical(_without_cache_markers(m)) for m in messages]
        if len(encoded) < len(self._messages):
            raise PrefixMutation("messages_truncated")
        for index, (before, now) in enumerate(zip(self._messages, encoded)):
            if before != now:
                raise PrefixMutation(f"message_{index}")
        self._messages = encoded
