"""Typed environment readers used only by service configuration modules."""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Optional


def text(name: str, default: Optional[str] = None) -> str:
    value = os.environ.get(name, default)
    if value is None or value == "":
        raise ValueError(f"{name} must be configured")
    return value


def integer(
    name: str,
    default: int,
    *,
    minimum: Optional[int] = None,
    maximum: Optional[int] = None,
) -> int:
    try:
        value = int(text(name, str(default)))
    except ValueError as exc:
        raise ValueError(f"{name} must be an integer") from exc
    if minimum is not None and value < minimum:
        raise ValueError(f"{name} must be at least {minimum}")
    if maximum is not None and value > maximum:
        raise ValueError(f"{name} must be at most {maximum}")
    return value


def boolean(name: str, default: bool = False) -> bool:
    value = text(name, "1" if default else "0").lower()
    if value not in {"0", "1", "false", "true"}:
        raise ValueError(f"{name} must be 0/1 or false/true")
    return value in {"1", "true"}


def queue_key_prefix(name: str) -> str:
    return f"{text('REDIS_KEY_PREFIX', 'truehero')}:{name}"


@dataclass(frozen=True)
class QueueSettings:
    redis_url: str
    device: str

    @classmethod
    def from_env(cls) -> QueueSettings:
        return cls(text("REDIS_URL"), text("TRUEHERO_DEVICE", "n/a"))


@dataclass(frozen=True)
class StorageSettings:
    endpoint: str
    bucket: str
    region: str

    @classmethod
    def from_env(cls) -> StorageSettings:
        return cls(
            text("S3_ENDPOINT_URL"), text("S3_BUCKET"), text("S3_REGION", "us-east-1")
        )
