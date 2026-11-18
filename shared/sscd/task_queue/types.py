"""Shared task records, handler signatures and queue protocol constants."""

from typing import Any, Callable, Literal, Optional, TypedDict

TERMINAL_STATES = {"completed", "failed"}
JOB_TTL_SECONDS = 30 * 24 * 3600


class TaskRecord(TypedDict):
    """Durable queue envelope; result schemas belong to each task's caller."""

    id: str
    kind: str
    status: Literal["queued", "running", "completed", "failed"]
    result: Any
    error: Optional[str]
    created_at: float
    updated_at: float
    duration_seconds: Optional[float]
    worker_id: Optional[str]


TaskHandler = Callable[[str, bytes], Any]
