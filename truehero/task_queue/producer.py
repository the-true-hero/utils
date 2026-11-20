"""Producer and result client for Redis Stream tasks."""

from __future__ import annotations

import json
import threading
import time
import uuid
from typing import Optional

import redis

from truehero.settings import QueueSettings, queue_key_prefix
from truehero.task_queue.monitoring import QueueMonitor
from truehero.task_queue.types import JOB_TTL_SECONDS, TERMINAL_STATES, TaskRecord


class TaskProducer:
    def __init__(
        self,
        name: str,
        *,
        connection: Optional[QueueSettings] = None,
        client: Optional[redis.Redis] = None,
    ) -> None:
        if not name or ":" in name or "/" in name:
            raise ValueError("queue name must be a nonempty name without ':' or '/'")
        self.name = name
        self.connection = connection or (
            QueueSettings("", "n/a") if client is not None else QueueSettings.from_env()
        )
        self.client = client or redis.Redis.from_url(
            self.connection.redis_url,
            decode_responses=True,
            socket_connect_timeout=5,
            socket_timeout=30,
            health_check_interval=30,
        )
        self._owns_client = client is None
        self.prefix = queue_key_prefix(name)
        self.stream = self.prefix + ":stream"
        self.monitor = QueueMonitor(self.client, name)
        self._stop = threading.Event()
        self.client.ping()

    def task_key(self, task_id: str) -> str:
        return self.prefix + ":job:" + task_id

    def completion_key(self, task_id: str) -> str:
        return self.prefix + ":done:" + task_id

    def submit(self, kind: str, payload: bytes) -> str:
        """Store a UTF-8 payload directly; handlers receive its original bytes."""
        if self._stop.is_set():
            raise RuntimeError("queue is closed")
        task_id = uuid.uuid4().hex
        now = time.time()
        text = bytes(payload).decode("utf-8")
        task = TaskRecord(
            id=task_id,
            kind=kind,
            status="queued",
            result=None,
            error=None,
            created_at=now,
            updated_at=now,
            duration_seconds=None,
            worker_id=None,
        )
        pipe = self.client.pipeline(transaction=True)
        pipe.hset(
            self.task_key(task_id), "data", json.dumps(task, separators=(",", ":"))
        )
        pipe.expire(self.task_key(task_id), JOB_TTL_SECONDS)
        pipe.xadd(
            self.stream,
            dict(id=task_id, kind=kind, payload=text, created_at=str(now)),
        )
        pipe.hincrby(self.prefix + ":counts", "queued", 1)
        pipe.execute()
        return task_id

    def get(self, task_id: str) -> Optional[TaskRecord]:
        raw = self.client.hget(self.task_key(task_id), "data")
        if raw is None:
            return None
        task = json.loads(raw)
        task.pop("payload", None)  # Older queued records included the internal payload.
        return task

    def wait(self, task_id: str, timeout: float = 900) -> Optional[TaskRecord]:
        """Block on a durable, fan-out completion stream; return state at deadline.

        The result and event commit together. Reading from 0-0 handles completion
        before subscription; each waiter has its own cursor. Periodic state reads
        also handle expired events and reconnects without losing durable results.
        """
        deadline = time.monotonic() + max(0, timeout)
        cursor = "0-0"
        while True:
            try:
                task = self.get(task_id)
                remaining = deadline - time.monotonic()
                if task is None or task["status"] in TERMINAL_STATES or remaining <= 0:
                    return task
                if self._stop.is_set():
                    raise RuntimeError("queue is closed")
                events = self.client.xread(
                    {self.completion_key(task_id): cursor},
                    count=1,
                    block=max(1, min(1000, int(remaining * 1000))),
                )
                if events:
                    cursor = events[0][1][-1][0]
            except (redis.exceptions.ConnectionError, redis.exceptions.TimeoutError):
                if time.monotonic() >= deadline:
                    raise
                self._stop.wait(min(0.1, max(0, deadline - time.monotonic())))

    def close(self) -> None:
        """Close this client after its consumers have stopped."""
        self._stop.set()
        if self._owns_client:
            self.client.close()
