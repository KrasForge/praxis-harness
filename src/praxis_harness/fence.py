"""Worker-local fence: once the registry supersedes this worker's generation, nothing may write."""

from collections.abc import Callable


class FenceRevoked(RuntimeError):
    def __init__(self, reason: str):
        self.reason = reason
        super().__init__(reason)


class Fence:
    """Tracks whether this worker generation may still act.

    Revocation is one-way. Listeners run synchronously on revoke, so running attempts can be
    cancelled before the next write or tool call.
    """

    def __init__(self, generation: int):
        if type(generation) is not int or generation < 1:
            raise ValueError("invalid_fence_generation")
        self.generation = generation
        self._reason: str | None = None
        self._listeners: list[Callable[[str], None]] = []

    @property
    def revoked(self) -> bool:
        return self._reason is not None

    @property
    def reason(self) -> str | None:
        return self._reason

    def on_revoke(self, listener: Callable[[str], None]) -> None:
        self._listeners.append(listener)

    def revoke(self, reason: str) -> None:
        if self._reason is not None:
            return
        self._reason = reason
        for listener in list(self._listeners):
            listener(reason)

    def check(self) -> None:
        if self._reason is not None:
            raise FenceRevoked(self._reason)
