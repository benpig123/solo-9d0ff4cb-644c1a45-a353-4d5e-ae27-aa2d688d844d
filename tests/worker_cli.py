"""独立进程入口，供跨进程一致性测试与手工演练使用。

用法：
    python tests/worker_cli.py <命令> [参数...]

命令：
    init                                  初始化/打开共享状态库
    open <internal_ip> <up_ip> <up_port>  建连，成功时打印连接 JSON
    close <connection_id>                 关闭连接并登记冷却
    advance <seconds>                     推进演练时钟
    snapshot                              打印快照 JSON
    hold-write <marker> <seconds>         开一个写事务写入标记，然后故意不提交，
                                          睡 <seconds> 秒后不提交直接退出（模拟崩溃）
    state-after-crash <marker>            读取标记与快照

所有输出都是单行 JSON，方便测试进程解析。状态库路径取 NATLAB_DB_PATH。
"""

from __future__ import annotations

import json
import os
import sys
import time

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from natlab.db import Database  # noqa: E402
from natlab.core import NatError, NatTable  # noqa: E402


def emit(payload: dict) -> None:
    print(json.dumps(payload, ensure_ascii=False), flush=True)


def table() -> NatTable:
    path = os.environ.get("NATLAB_DB_PATH")
    if not path:
        raise SystemExit("NATLAB_DB_PATH 未设置")
    return NatTable(db_path=path)


def main(argv: list[str]) -> int:
    command = argv[1] if len(argv) > 1 else "snapshot"
    if command == "init":
        t = table()
        emit({"ok": True, "db": t.db_path, "cooldown_seconds": t.cooldown_seconds})
        return 0
    if command == "open":
        t = table()
        try:
            conn = t.open_connection(argv[2], 51515, argv[3], int(argv[4]))
        except NatError as exc:
            emit({"ok": False, "error": exc.to_dict()})
            return 1
        emit({"ok": True, "connection": conn})
        return 0
    if command == "close":
        t = table()
        try:
            result = t.close_connection(int(argv[2]))
        except NatError as exc:
            emit({"ok": False, "error": exc.to_dict()})
            return 1
        emit({"ok": True, "result": result})
        return 0
    if command == "advance":
        t = table()
        emit({"ok": True, "result": t.advance(int(argv[2]))})
        return 0
    if command == "snapshot":
        emit({"ok": True, "snapshot": table().snapshot()})
        return 0
    if command == "hold-write":
        # 直接操作 Database，模拟一次“写到一半进程退出”的变更：插入一条连接
        # 后不 COMMIT。SIGKILL 退出时 SQLite 会丢弃整个事务。
        marker = argv[2]
        seconds = float(argv[3]) if len(argv) > 3 else 30
        db = Database(os.environ["NATLAB_DB_PATH"])
        conn = db._connect(readonly=False)  # noqa: SLF001 - 测试专用旁路
        conn.execute("BEGIN IMMEDIATE")
        conn.execute(
            """
            INSERT INTO connections
                (id, internal_ip, internal_port, upstream_ip, upstream_port,
                 public_port, created_at)
            VALUES (?, '10.9.9.9', 9999, '198.51.100.250', 9999, 65000, 0)
            """,
            (900000 + len(marker),),
        )
        emit({"ok": True, "holding": True, "marker": marker})
        time.sleep(seconds)
        # 故意不提交，直接以 __exit__ 之外的路径进程退出。
        conn.close()
        emit({"ok": True, "holding": False})
        return 0
    if command == "state-after-crash":
        t = table()
        snapshot = t.snapshot()
        marker = argv[2] if len(argv) > 2 else ""
        leaked = [
            c
            for c in snapshot["connections"]
            if c["upstream"]["ip"] == "198.51.100.250"
        ]
        emit(
            {
                "ok": True,
                "marker": marker,
                "leaked_rows": leaked,
                "snapshot": snapshot,
            }
        )
        return 0
    raise SystemExit(f"未知命令：{command}")


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
