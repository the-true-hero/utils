"""Worker presence, model metadata and task statistics."""

from __future__ import annotations

import json
import logging
import os
import socket
import time
from typing import TYPE_CHECKING, Any, Callable, Optional

import redis

from truehero.settings import queue_key_prefix

if TYPE_CHECKING:
    from truehero.task_queue.types import TaskRecord

logger = logging.getLogger(__name__)


class QueueMonitor:
    def __init__(self, client: redis.Redis, name: str) -> None:
        self.client = client
        self.name = name
        self.prefix = queue_key_prefix(name)
        self.stream = self.prefix + ":stream"
        self.node = os.environ.get("WORKER_NODE", "").strip()

    def publish(
        self,
        consumer: str,
        status: str,
        *,
        device: str,
        task: Optional[TaskRecord] = None,
        telemetry_provider: Optional[Callable[[], dict[str, Any]]] = None,
        metadata: Optional[dict[str, Any]] = None,
    ) -> None:
        telemetry = None
        if telemetry_provider:
            try:
                telemetry = telemetry_provider()
            except Exception:
                logger.exception("Worker telemetry collection failed")
        value = dict(
            id=consumer,
            role=self.name,
            status=status,
            current_task=task["id"] if task else None,
            device=device,
            host=socket.gethostname(),
            pid=os.getpid(),
            started=task["created_at"] if task else None,
            heartbeat=time.time(),
            telemetry=telemetry,
            metadata=metadata,
        )
        if self.node:
            value["node"] = self.node
        self.client.hset(
            self.prefix + ":workers", consumer, json.dumps(value, separators=(",", ":"))
        )

    def remove(self, consumer: str) -> None:
        self.client.hdel(self.prefix + ":workers", consumer)

    def record_completion(
        self, pipe: redis.client.Pipeline, task_id: str, duration: float
    ) -> None:
        now = time.time()
        pipe.zadd(self.prefix + ":recent", {f"{task_id}|{duration}": now})
        pipe.zremrangebyscore(self.prefix + ":recent", "-inf", now - 86400)

    def live_workers(self) -> list[dict[str, Any]]:
        now = time.time()
        workers = [
            json.loads(raw)
            for raw in self.client.hgetall(self.prefix + ":workers").values()
        ]
        return [
            worker
            for worker in workers
            if now - float(worker.get("heartbeat", 0)) <= 15
        ]

    def metrics(self, include_workers: bool = False) -> dict[str, Any]:
        now = time.time()
        counts = self.client.hgetall(self.prefix + ":counts")
        values = {
            key: int(counts.get(key, 0))
            for key in ("queued", "running", "completed", "failed")
        }
        recent = self.client.zrevrange(self.prefix + ":recent", 0, 99, withscores=True)
        durations = sorted(float(member.split("|", 1)[1]) for member, _ in recent)
        recent_hour = int(
            self.client.zcount(self.prefix + ":recent", now - 3600, "+inf")
        )
        oldest = self.client.xrange(self.stream, min="-", max="+", count=1)
        result = dict(
            queue="redis-streams",
            counts=values,
            completed_last_hour=recent_hour,
            throughput_tasks_per_second=recent_hour / 3600,
            queued_oldest_seconds=(
                max(0, now - float(oldest[0][1].get("created_at", now)))
                if oldest
                else 0
            ),
            recent_sample_size=len(durations),
            mean_duration_seconds=(
                sum(durations) / len(durations) if durations else None
            ),
            p50_duration_seconds=durations[len(durations) // 2] if durations else None,
            p95_duration_seconds=(
                durations[min(len(durations) - 1, int(len(durations) * 0.95))]
                if durations
                else None
            ),
        )
        if include_workers:
            workers = self.live_workers()
            result.update(
                workers=sorted(
                    workers,
                    key=lambda worker: (worker.get("host", ""), worker.get("pid", 0)),
                ),
                worker_threads_live=len(workers),
                worker_processes_live=len(
                    {(worker.get("host"), worker.get("pid")) for worker in workers}
                ),
            )
        return result
