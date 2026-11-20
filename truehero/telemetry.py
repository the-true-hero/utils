"""Best-effort host and NVIDIA GPU telemetry without a separate agent."""

from __future__ import annotations

import csv
import io
import os
import shutil
import subprocess
import threading
import time
from pathlib import Path
from typing import Any, Optional


class DeviceMetricsCollector:
    """Collect host/GPU metrics with an instance-local, thread-safe sample cache."""

    def __init__(self, refresh_interval: float = 2.0) -> None:
        self._refresh_interval = refresh_interval
        self._lock = threading.Lock()
        self._snapshot: Optional[dict[str, Any]] = None
        self._expires_at = 0.0
        self._cpu_previous: Optional[tuple[int, int]] = None

    @staticmethod
    def _memory() -> Optional[dict[str, Any]]:
        values = {}
        try:
            for line in Path("/proc/meminfo").read_text().splitlines():
                key, value = line.split(":", 1)
                values[key] = int(value.strip().split()[0]) * 1024
        except Exception:
            return None
        total = values.get("MemTotal")
        available = values.get("MemAvailable")
        return {
            "total_bytes": total,
            "available_bytes": available,
            "used_percent": (
                round(100 * (total - available) / total, 1)
                if total and available is not None
                else None
            ),
        }

    @staticmethod
    def _cpu_totals() -> tuple[int, int]:
        fields = Path("/proc/stat").read_text().splitlines()[0].split()[1:]
        values = [int(x) for x in fields]
        return sum(values), values[3] + (values[4] if len(values) > 4 else 0)

    @staticmethod
    def _gpus() -> tuple[list[dict[str, Any]], Optional[str]]:
        executable = shutil.which("nvidia-smi")
        wsl_executable = Path("/usr/lib/wsl/lib/nvidia-smi")
        if executable is None:
            executable = (
                str(wsl_executable) if wsl_executable.is_file() else "nvidia-smi"
            )
        command = [
            executable,
            "--query-gpu=index,name,utilization.gpu,memory.used,memory.total,temperature.gpu,power.draw,uuid",
            "--format=csv,noheader,nounits",
        ]
        try:
            result = subprocess.run(
                command, capture_output=True, text=True, timeout=1, check=True
            )
            devices = []
            for row in csv.reader(io.StringIO(result.stdout), skipinitialspace=True):
                if len(row) < 8:
                    continue
                number = lambda value: (
                    None
                    if value.strip().upper() in {"N/A", "NA", "[NOT SUPPORTED]", ""}
                    else float(value)
                )
                uuid = row[7].strip()
                devices.append(
                    {
                        "index": int(row[0]),
                        "name": row[1],
                        "utilization_percent": number(row[2]),
                        "memory_used_bytes": int(float(row[3]) * 1024**2),
                        "memory_total_bytes": int(float(row[4]) * 1024**2),
                        "temperature_c": number(row[5]),
                        "power_watts": number(row[6]),
                        "uuid": uuid if uuid.startswith("GPU-") else None,
                    }
                )
            return devices, None
        except Exception as exc:
            return [], repr(exc)

    def collect(self) -> dict[str, Any]:
        with self._lock:
            # Check the monotonic deadline after acquiring the sampling lock.
            if self._snapshot is not None and time.monotonic() < self._expires_at:
                return self._snapshot
            try:
                load = os.getloadavg()
            except (AttributeError, OSError):
                load = None
            cpu_busy = None
            try:
                total, idle = self._cpu_totals()
                if self._cpu_previous is None:
                    self._cpu_previous = (total, idle)
                    time.sleep(0.1)
                    total, idle = self._cpu_totals()
                dt = total - self._cpu_previous[0]
                di = idle - self._cpu_previous[1]
                if dt > 0:
                    cpu_busy = round(100 * (dt - di) / dt, 1)
                self._cpu_previous = (total, idle)
            except Exception:
                pass
            gpus, gpu_error = self._gpus()
            self._snapshot = {
                "sampled_at_unix": time.time(),
                "host": {
                    "cpu_count": os.cpu_count(),
                    "cpu_utilization_percent": cpu_busy,
                    "load_average_1_5_15": list(load) if load else None,
                    "memory": self._memory(),
                },
                "gpus": gpus,
                "gpu_available": bool(gpus),
            }
            if gpu_error:
                self._snapshot["gpu_error"] = gpu_error
            self._expires_at = time.monotonic() + self._refresh_interval
            return self._snapshot
