"""Worker-local secret provider: secret names resolve to values held in the worker's environment."""

import os
from collections.abc import Mapping


class EnvironmentSecrets:
    """Praxis ``SecretProvider`` reading ``name -> environment variable`` from the worker's own
    environment. Resolution happens only for names the kernel granted (Praxis ``WorkerSecrets``)."""

    def __init__(self, sources: Mapping[str, str], environ: Mapping[str, str] | None = None):
        self.sources = dict(sources)
        self.environ = os.environ if environ is None else environ

    def resolve(self, name: str) -> str:
        variable = self.sources.get(name)
        value = self.environ.get(variable) if variable else None
        if not value:
            raise LookupError("secret_not_configured")
        return value
