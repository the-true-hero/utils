"""Consumer execution, renewable leases and crash recovery for Redis tasks.

Delivery is at least once. Results and cleanup commit before acknowledgement;
handlers must tolerate replay after interruption of external side effects.
"""

from __future__ import annotations

import json
import logging
import os
import socket
import threading
import time
import uuid
from contextlib import suppress
from typing import Any, Callable, Optional

import redis

from truehero.task_queue.producer import TaskProducer
from truehero.task_queue.types import (
    JOB_TTL_SECONDS,
    TERMINAL_STATES,
    TaskHandler,
    TaskRecord,
)

logger = logging.getLogger(__name__)
HEARTBEAT_SECONDS = 5
RECLAIM_IDLE_MS = 60_000


class TaskConsumer:
    def __init__(
        self,
        queue: TaskProducer,
        handler: TaskHandler,
        *,
        workers: int = 1,
        telemetry_provider: Optional[Callable[[], dict[str, Any]]] = None,
        result_ttl: int = JOB_TTL_SECONDS,
        on_finished: Optional[Callable[[str, bytes], None]] = None,
        worker_metadata: Optional[dict[str, Any]] = None,
    ) -> None:
        if not callable(handler):
            raise ValueError("consumer requires a callable handler")
        if workers < 1:
            raise ValueError("consumer worker count must be positive")
        self.queue = queue
        self.client = queue.client
        self.name = queue.name
        self.prefix = queue.prefix
        self.stream = queue.stream
        self.group = "workers"
        self.handler = handler
        self.workers = workers
        self.telemetry_provider = telemetry_provider
        self.result_ttl = result_ttl
        self.on_finished = on_finished
        self.worker_metadata = worker_metadata
        self._stop = threading.Event()
        self.threads: list[threading.Thread] = []

    def _ensure_group(self) -> None:
        try:
            self.client.xgroup_create(self.stream, self.group, id="0-0", mkstream=True)
        except redis.exceptions.ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise

    def start(self) -> None:
        """Start consuming explicitly; construction never starts threads."""
        if self._stop.is_set():
            raise RuntimeError("consumer is closed")
        if self.threads:
            raise RuntimeError("consumer is already started")
        self._ensure_group()
        try:
            for number in range(self.workers):
                thread = threading.Thread(
                    target=self.worker, name=f"{self.name}-worker-{number}", daemon=True
                )
                thread.start()
                self.threads.append(thread)
        except Exception:
            self.close()
            raise

    def _report(
        self, consumer: str, status: str, task: Optional[TaskRecord] = None
    ) -> None:
        self.queue.monitor.publish(
            consumer,
            status,
            device=self.queue.connection.device,
            task=task,
            telemetry_provider=self.telemetry_provider,
            metadata=self.worker_metadata,
        )

    def _claim_task(self, consumer: str, task_id: str) -> Optional[TaskRecord]:
        key = self.queue.task_key(task_id)
        while True:
            with self.client.pipeline() as pipe:
                try:
                    pipe.watch(key)
                    raw = pipe.hget(key, "data")
                    if raw is None:
                        return None
                    task = json.loads(raw)
                    if task["status"] in TERMINAL_STATES:
                        return None
                    was_queued = task["status"] == "queued"
                    task.update(
                        status="running", worker_id=consumer, updated_at=time.time()
                    )
                    task.pop("payload", None)
                    pipe.multi()
                    pipe.hset(key, "data", json.dumps(task, separators=(",", ":")))
                    if was_queued:
                        pipe.hincrby(self.prefix + ":counts", "queued", -1)
                        pipe.hincrby(self.prefix + ":counts", "running", 1)
                    pipe.execute()
                    return task
                except redis.exceptions.WatchError:
                    continue

    def _finish(
        self,
        task: TaskRecord,
        status: str,
        result: Any,
        error: Optional[str],
        duration: float,
        consumer: str,
    ) -> bool:
        key = self.queue.task_key(task["id"])
        while True:
            with self.client.pipeline() as pipe:
                try:
                    pipe.watch(key)
                    raw = pipe.hget(key, "data")
                    if raw is None:
                        return False
                    current = json.loads(raw)
                    if (
                        current["status"] != "running"
                        or current.get("worker_id") != consumer
                    ):
                        return False
                    current.update(
                        status=status,
                        result=result,
                        error=error,
                        updated_at=time.time(),
                        duration_seconds=duration,
                        worker_id=consumer,
                    )
                    current.pop("payload", None)
                    pipe.multi()
                    pipe.hset(key, "data", json.dumps(current, separators=(",", ":")))
                    pipe.expire(key, self.result_ttl)
                    event_key = self.queue.completion_key(task["id"])
                    pipe.xadd(
                        event_key, {"status": status}, maxlen=1, approximate=False
                    )
                    pipe.expire(event_key, min(self.result_ttl, 3600))
                    pipe.hincrby(self.prefix + ":counts", "running", -1)
                    pipe.hincrby(self.prefix + ":counts", status, 1)
                    if status == "completed":
                        self.queue.monitor.record_completion(pipe, task["id"], duration)
                    pipe.execute()
                    return True
                except redis.exceptions.WatchError:
                    continue

    def _acknowledge(self, message_id: str) -> None:
        pipe = self.client.pipeline(transaction=True)
        pipe.xack(self.stream, self.group, message_id)
        pipe.xdel(self.stream, message_id)
        pipe.execute()

    def _heartbeat(
        self, stop: threading.Event, consumer: str, message_id: str, task: TaskRecord
    ) -> None:
        while not stop.wait(HEARTBEAT_SECONDS):
            try:
                # Renew the Redis pending-message idle timer, not just the UI heartbeat.
                # Only the current pending owner may renew; an old worker must
                # not steal a message back after a newer consumer reclaims it.
                renewed = self.client.eval(
                    "local p=redis.call('XPENDING',KEYS[1],ARGV[1],ARGV[2],ARGV[2],1); "
                    "if #p==0 or p[1][2]~=ARGV[3] then return 0 end; "
                    "redis.call('XCLAIM',KEYS[1],ARGV[1],ARGV[3],0,ARGV[2],'JUSTID'); return 1",
                    1,
                    self.stream,
                    self.group,
                    message_id,
                    consumer,
                )
                if not renewed:
                    return
                self._report(consumer, "busy", task)
            except Exception:
                logger.exception("Job heartbeat failed")

    def _finalize(self, message: dict[str, str]) -> None:
        if self.on_finished is not None:
            self.on_finished(message["kind"], message["payload"].encode("utf-8"))

    def _run_message(
        self, consumer: str, message_id: str, message: dict[str, str]
    ) -> None:
        task = self._claim_task(consumer, message["id"])
        if task is None:
            self._finalize(message)
            self._acknowledge(message_id)
            return
        self._report(consumer, "busy", task)
        stop = threading.Event()
        heartbeat = threading.Thread(
            target=self._heartbeat, args=(stop, consumer, message_id, task), daemon=True
        )
        heartbeat.start()
        started = time.perf_counter()
        try:
            try:
                result = self.handler(
                    message["kind"], message["payload"].encode("utf-8")
                )
                status, error = "completed", None
            except Exception as exc:
                logger.exception("Task %s failed", task["id"])
                result, status, error = None, "failed", repr(exc)
            # Persistence errors propagate to the consumer loop. The pending message
            # stays unacknowledged and can be reclaimed after this worker's lease ends.
            if self._finish(
                task, status, result, error, time.perf_counter() - started, consumer
            ):
                self._finalize(message)
                self._acknowledge(message_id)
        finally:
            stop.set()
            heartbeat.join()
            with suppress(redis.exceptions.RedisError):
                self._report(consumer, "idle")

    def worker(self) -> None:
        consumer = f"{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"
        next_heartbeat = 0
        reclaim_cursor = "0-0"
        try:
            while not self._stop.is_set():
                try:
                    if time.monotonic() >= next_heartbeat:
                        self._report(consumer, "idle")
                        next_heartbeat = time.monotonic() + HEARTBEAT_SECONDS
                    # Check recovery even when new work keeps arriving.
                    reclaimed = self.client.xautoclaim(
                        self.stream,
                        self.group,
                        consumer,
                        RECLAIM_IDLE_MS,
                        reclaim_cursor,
                        count=1,
                    )
                    reclaim_cursor = reclaimed[0]
                    entries = reclaimed[1]
                    if not entries:
                        messages = self.client.xreadgroup(
                            self.group,
                            consumer,
                            {self.stream: ">"},
                            count=1,
                            block=1000,
                        )
                        entries = [entry for _, batch in messages for entry in batch]
                    for message_id, message in entries:
                        self._run_message(consumer, message_id, message)
                except redis.exceptions.RedisError:
                    logger.exception("Queue %s Redis operation failed", self.name)
                    self._stop.wait(1)
                except Exception:
                    logger.exception("Queue %s consumer failed", self.name)
                    self._stop.wait(1)
        finally:
            with suppress(redis.exceptions.RedisError):
                self.queue.monitor.remove(consumer)

    def close(self, timeout: float = 30) -> bool:
        """Stop consumption and drain handlers; the caller owns the queue client."""
        self._stop.set()
        deadline = time.monotonic() + timeout
        for thread in self.threads:
            thread.join(max(0, deadline - time.monotonic()))
        stopped = not any(thread.is_alive() for thread in self.threads)
        if not stopped:
            logger.warning(
                "Queue %s has unfinished jobs; leases permit recovery after exit",
                self.name,
            )
        return stopped
