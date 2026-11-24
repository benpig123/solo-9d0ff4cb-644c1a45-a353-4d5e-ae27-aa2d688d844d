"""Flask 应用工厂：页面 + JSON API。

演练状态存放在 SQLite（``NATLAB_DB_PATH``，默认工作目录下的
``natlab.sqlite3``；容器内由 compose 指向共享卷 ``/data/natlab.sqlite3``），
由同一台机器上的多个 gunicorn worker 进程共用（见 Dockerfile / compose）。

API 约定：
* GET  /api/state            → 快照
* POST /api/*（变更类）       → {"snapshot": 快照, "result": 本次操作结果}
* 业务错误                    → HTTP 4xx + {"error": {code, message, details}}
"""

from __future__ import annotations

import os
import sqlite3
from functools import wraps
from typing import Any, Callable

from flask import Flask, jsonify, render_template, request

from .core import COOLDOWN_SECONDS, NatError, NatTable

DEFAULT_DB_PATH = "natlab.sqlite3"


def _db_path_from_env() -> str:
    raw = os.environ.get("NATLAB_DB_PATH")
    if raw is not None and raw.strip():
        return raw.strip()
    return DEFAULT_DB_PATH


def _json_body() -> dict[str, Any]:
    """读取 JSON 对象请求体；空 body 视为 {}。"""

    if not request.data:
        return {}
    payload = request.get_json(silent=True)
    if not isinstance(payload, dict):
        raise NatError("INVALID_JSON", "请求体必须是 JSON 对象")
    return payload


def _api(view: Callable[..., dict[str, Any]]):
    """把 NatError 统一转成 4xx JSON 响应；数据库忙则回 503。"""

    @wraps(view)
    def wrapper(*args, **kwargs):
        try:
            return jsonify(view(*args, **kwargs))
        except NatError as exc:
            return jsonify({"error": exc.to_dict()}), exc.status
        except sqlite3.OperationalError as exc:
            # 写锁在 busy_timeout 内仍拿不到（通常是极端的并发写），明确告知
            # 客户端稍后重试，而不是抛出 500。
            return (
                jsonify(
                    {
                        "error": {
                            "code": "STATE_BUSY",
                            "message": "演练状态库正忙，请稍后重试",
                            "details": {"reason": str(exc)},
                        }
                    }
                ),
                503,
            )

    return wrapper


def _cooldown_from_env(default: int) -> int | None:
    """读 NATLAB_COOLDOWN_SECONDS；未设置时返回 None，表示沿用状态库里的值。

    ``default`` 仅为保持调用方签名兼容；新库的冷却时长由 NatTable 用默认
    COOLDOWN_SECONDS 初始化。
    """

    raw = os.environ.get("NATLAB_COOLDOWN_SECONDS")
    if raw is None or not raw.strip():
        return None
    try:
        value = int(raw.strip())
    except ValueError as exc:
        raise RuntimeError(
            f"NATLAB_COOLDOWN_SECONDS 必须是整数秒，当前为 {raw!r}"
        ) from exc
    if value < 0:
        raise RuntimeError(f"NATLAB_COOLDOWN_SECONDS 不能为负数，当前为 {value}")
    return value


def create_app(
    *,
    cooldown_seconds: int | None = None,
    db_path: str | None = None,
) -> Flask:
    app = Flask(__name__)
    app.json.sort_keys = False

    if cooldown_seconds is None:
        cooldown_seconds = _cooldown_from_env(COOLDOWN_SECONDS)
    if cooldown_seconds is None:
        # 库已存在时以库里的冷却时长为准；新库用默认值。
        cooldown_seconds = COOLDOWN_SECONDS
    if db_path is None:
        db_path = _db_path_from_env()
    table = NatTable(cooldown_seconds=cooldown_seconds, db_path=db_path)
    app.extensions["nat_table"] = table

    @app.after_request
    def tag_worker(response):
        # 便于确认两个 gunicorn worker 确实在分担同一场演练的请求。
        response.headers["X-Natlab-Worker"] = str(os.getpid())
        return response

    def mutate(result: dict[str, Any]) -> dict[str, Any]:
        """变更类接口统一返回“最新快照 + 本次操作结果”。"""

        return {"snapshot": table.snapshot(), "result": result}

    @app.get("/")
    def index():
        return render_template("index.html", cooldown_seconds=table.cooldown_seconds)

    @app.get("/api/state")
    @_api
    def get_state():
        return table.snapshot()

    @app.post("/api/config")
    @_api
    def post_config():
        body = _json_body()
        return mutate(
            table.configure(
                body.get("public_ip"),
                body.get("port_min"),
                body.get("port_max"),
                replace=bool(body.get("replace", False)),
            )
        )

    @app.post("/api/reset")
    @_api
    def post_reset():
        return mutate(table.reset())

    @app.post("/api/clock/advance")
    @_api
    def post_advance():
        return mutate(table.advance(_json_body().get("seconds")))

    @app.post("/api/connections")
    @_api
    def post_connection():
        body = _json_body()
        return mutate(
            table.open_connection(
                body.get("internal_ip"),
                body.get("internal_port"),
                body.get("upstream_ip"),
                body.get("upstream_port"),
            )
        )

    @app.post("/api/connections/<connection_id>/close")
    @_api
    def post_close(connection_id: str):
        return mutate(table.close_connection(connection_id))

    @app.post("/api/replies")
    @_api
    def post_reply():
        body = _json_body()
        return mutate(
            table.simulate_reply(
                body.get("upstream_ip"),
                body.get("upstream_port"),
                body.get("public_port"),
            )
        )

    @app.get("/healthz")
    def healthz():
        return jsonify({"status": "ok"})

    return app
