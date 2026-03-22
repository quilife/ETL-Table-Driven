from __future__ import annotations

import hashlib
from abc import ABC, abstractmethod


class MaskStrategy(ABC):
    @abstractmethod
    def mask(self, value: str | None) -> str | None: ...

    @classmethod
    def for_key(cls, key: str) -> "MaskStrategy":
        return _REGISTRY[key]()


class HashSHA256Strategy(MaskStrategy):
    """SHA-256 hash. Used for account numbers, SSN, national IDs, MRNs."""

    def mask(self, value: str | None) -> str | None:
        if value is None:
            return None
        return hashlib.sha256(str(value).encode()).hexdigest()


class MaskLast4Strategy(MaskStrategy):
    """Mask all but last 4 chars. Used for card PANs, phone numbers."""

    def mask(self, value: str | None) -> str | None:
        if value is None:
            return None
        s = str(value)
        if len(s) <= 4:
            return "*" * len(s)
        return "*" * (len(s) - 4) + s[-4:]


class RedactStrategy(MaskStrategy):
    """Replace value with REDACTED. Used for salary, full_name in statistical outputs."""

    def mask(self, value: str | None) -> str | None:
        if value is None:
            return None
        return "REDACTED"


class PseudonymStrategy(MaskStrategy):
    """
    Deterministic pseudonym. Used for user_id in ML datasets, taxpayer_id
    for cross-agency analytics where join-ability must be preserved.
    """

    _PREFIX = "PSE"

    def mask(self, value: str | None) -> str | None:
        if value is None:
            return None
        digest = hashlib.sha256(str(value).encode()).hexdigest()[:12].upper()
        return f"{self._PREFIX}-{digest}"


class NoOpMaskStrategy(MaskStrategy):
    """No masking applied. Explicit 'none' strategy."""

    def mask(self, value: str | None) -> str | None:
        return value


_REGISTRY: dict[str, type[MaskStrategy]] = {
    "hash_sha256": HashSHA256Strategy,
    "mask_last4": MaskLast4Strategy,
    "redact": RedactStrategy,
    "pseudonym": PseudonymStrategy,
    "none": NoOpMaskStrategy,
}


def get_mask_strategy(key: str) -> MaskStrategy:
    klass = _REGISTRY.get(key)
    if not klass:
        raise ValueError(
            f"Unknown mask_strategy '{key}'. Available: {sorted(_REGISTRY)}")
    return klass()
