# truehero utils

embed 和 webapp 共用的 Python 运行库。发行包名为 `truehero-runtime`，导入路径为 `truehero`。

- `features.py` 和 `schemas.py` 定义推理消息和类型。
- `task_queue/` 实现 Redis Streams 队列、任务状态和 worker 心跳。
- `storage.py`、`settings.py` 和 `telemetry.py` 分别负责 S3、环境配置和设备指标。

把此仓库与 `embed`、`webapp` 放在同一目录。Docker Compose 和集成测试会直接使用此仓库作为构建上下文。在本机开发时，从此目录运行 `python -m pip install -e .`。
