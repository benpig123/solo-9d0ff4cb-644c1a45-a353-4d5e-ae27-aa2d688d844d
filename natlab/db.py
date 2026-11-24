"""SQLite 存储层：多进程共用的演练状态库。

为什么用 SQLite：

* 两个 gunicorn worker 是独立进程，进程内锁/内存表无法跨进程生效；本文件所在
  目录（NATLAB_DB_PATH）交给两个进程共用同一张本地表。
* WAL 模式让“读”不需要等“写”提交：读者拿到的是一致性快照，且总是上一次
  已提交的状态，绝不会看到另一进程未提交的半成品。
* 写操作统一用 ``BEGIN IMMEDIATE``：同一时刻只有一个进程能写，抢最后一个
  公网端口、关闭连接并登记冷却都在一个事务里完成，进程崩溃则整体回滚。

只读事务不执行任何 PRAGMA 写操作（例如 ``journal_mode``），也不在读取时
清理过期数据；过期冷却在查询结果里按演练时钟过滤，物理清理放到写事务中。
这样 ``/api/state`` 在另一个进程持写锁期间也能立即返回。
"""

from __future__ import annotations

import atexit
import logging
import os
import shutil
import sqlite3
import tempfile
import time
from contextlib import contextmanager
from typing import Iterator

SCHEMA_VERSION = 1
BUSY_TIMEOUT_MS = 10_000
# 初始化时切换 WAL 需要短暂写锁；两个 worker 同时启动时给彼此一点时间。
_WAL_RETRY_SECONDS = 10.0

logger = logging.getLogger(__name__)

_SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    id               INTEGER PRIMARY KEY CHECK (id = 1),
    now              INTEGER NOT NULL,
    seq              INTEGER NOT NULL,
    public_ip        TEXT,
    port_min         INTEGER,
    port_max         INTEGER,
    cooldown_seconds INTEGER NOT NULL,
    CHECK (
        (public_ip IS NULL AND port_min IS NULL AND port_max IS NULL)
        OR (public_ip IS NOT NULL AND port_min IS NOT NULL AND port_max IS NOT NULL)
    )
);

CREATE TABLE IF NOT EXISTS connections (
    id            INTEGER PRIMARY KEY,
    internal_ip   TEXT    NOT NULL,
    internal_port INTEGER NOT NULL,
    upstream_ip   TEXT    NOT NULL,
    upstream_port INTEGER NOT NULL,
    public_port   INTEGER NOT NULL,
    created_at    INTEGER NOT NULL,
    UNIQUE (public_port, upstream_ip, upstream_port)
);

CREATE INDEX IF NOT EXISTS idx_connections_upstream
    ON connections (upstream_ip, upstream_port);

CREATE TABLE IF NOT EXISTS cooldowns (
    public_port   INTEGER NOT NULL,
    upstream_ip   TEXT    NOT NULL,
    upstream_port INTEGER NOT NULL,
    internal_ip   TEXT    NOT NULL,
    internal_port INTEGER NOT NULL,
    connection_id INTEGER NOT NULL,
    closed_at     INTEGER NOT NULL,
    until         INTEGER NOT NULL,
    PRIMARY KEY (public_port, upstream_ip, upstream_port)
);

CREATE INDEX IF NOT EXISTS idx_cooldowns_until ON cooldowns (until);
CREATE INDEX IF NOT EXISTS idx_cooldowns_upstream ON cooldowns (upstream_ip, upstream_port);
"""


class Database:
    """一个 SQLite 文件（或临时文件）上的事务边界。

    不维持长连接：每次读写都打开新连接，避免线程间共享连接带来的状态串扰，
    也保证进程退出时内核会释放所有锁。连接创建成本远低于一次 HTTP 请求。
    """

    def __init__(
        self,
        path: str | os.PathLike[str] | None = None,
        *,
        cooldown_seconds: int = 60,
        start_at: int = 0,
        busy_timeout_ms: int = BUSY_TIMEOUT_MS,
    ) -> None:
        self.busy_timeout_ms = busy_timeout_ms
        if path is None or not str(path).strip():
            # 单元测试/单进程直接构造 NatTable 时使用私有临时库；容器与多
            # worker 部署必须通过 NATLAB_DB_PATH 指定持久化文件。
            tempdir = tempfile.mkdtemp(prefix="natlab-")
            atexit.register(shutil.rmtree, tempdir, ignore_errors=True)
            path = os.path.join(tempdir, "natlab.sqlite3")
        self.path = os.path.abspath(os.fspath(path))
        directory = os.path.dirname(self.path)
        os.makedirs(directory, exist_ok=True)
        self._initialize(cooldown_seconds=cooldown_seconds, start_at=start_at)

    # ------------------------------------------------------------------ 事务

    def _connect(self, *, readonly: bool) -> sqlite3.Connection:
        connection = sqlite3.connect(
            self.path,
            timeout=self.busy_timeout_ms / 1000,
            isolation_level=None,  # 事务由下面的上下文管理器显式控制
            check_same_thread=False,
        )
        connection.row_factory = sqlite3.Row
        connection.execute(f"PRAGMA busy_timeout = {self.busy_timeout_ms}")
        if readonly:
            # 只读连接既不能也不应该触发 WAL checkpoint 或任何写锁。
            connection.execute("PRAGMA query_only = ON")
        else:
            # 已提交的演练必须能扛住进程崩溃；WAL + FULL 下每次提交都落盘。
            connection.execute("PRAGMA synchronous = FULL")
        return connection

    @contextmanager
    def read(self) -> Iterator[sqlite3.Connection]:
        """一致性只读快照；WAL 下不会被写事务阻塞。"""

        connection = self._connect(readonly=True)
        try:
            connection.execute("BEGIN")
            yield connection
            connection.execute("COMMIT")
        except BaseException:
            try:
                connection.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            connection.close()

    @contextmanager
    def write(self) -> Iterator[sqlite3.Connection]:
        """串行化写事务：两个 worker 的写操作在这里排队，而不是互相覆盖。"""

        connection = self._connect(readonly=False)
        try:
            connection.execute("BEGIN IMMEDIATE")
            yield connection
            connection.execute("COMMIT")
        except BaseException:
            try:
                connection.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            connection.close()

    # ------------------------------------------------------------------ 初始化

    def _initialize(self, *, cooldown_seconds: int, start_at: int) -> None:
        self._enable_wal()
        # 快路径：库已经初始化过就只读一次版本和冷却时长，不取任何写锁。
        # 另一个 worker 正在写演练状态时，本 worker 也能正常启动。
        with self.read() as reader:
            version = reader.execute("PRAGMA user_version").fetchone()[0]
            row = None
            if version == SCHEMA_VERSION:
                row = reader.execute(
                    "SELECT cooldown_seconds FROM meta WHERE id = 1"
                ).fetchone()
        if row is not None:
            self._use_cooldown(int(row["cooldown_seconds"]), cooldown_seconds)
            return

        connection = self._connect(readonly=False)
        try:
            connection.execute("BEGIN IMMEDIATE")
            version = connection.execute("PRAGMA user_version").fetchone()[0]
            if version not in (0, SCHEMA_VERSION):
                raise RuntimeError(
                    f"演练状态库版本为 {version}，当前程序只支持 {SCHEMA_VERSION}：{self.path}"
                )
            # 逐条执行而不是 executescript：后者会先隐式 COMMIT，破坏这里
            # 的 BEGIN IMMEDIATE 初始化事务。
            for statement in _SCHEMA.split(";"):
                if statement.strip():
                    connection.execute(statement)
            connection.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
            connection.execute(
                """
                INSERT OR IGNORE INTO meta
                    (id, now, seq, public_ip, port_min, port_max, cooldown_seconds)
                VALUES (1, ?, 0, NULL, NULL, NULL, ?)
                """,
                (start_at, cooldown_seconds),
            )
            connection.execute("COMMIT")
        except BaseException:
            try:
                connection.execute("ROLLBACK")
            except sqlite3.Error:
                pass
            raise
        finally:
            connection.close()

        with self.read() as reader:
            row = reader.execute("SELECT cooldown_seconds FROM meta WHERE id = 1").fetchone()
        self._use_cooldown(int(row["cooldown_seconds"]), cooldown_seconds)

    def _use_cooldown(self, stored: int, requested: int) -> None:
        self.cooldown_seconds = stored
        if stored != requested:
            # 库里已经存在演练记录时，以库里的冷却时长为准，避免两个 worker
            # 因环境变量不一致而算出不同的冷却截止时间。
            logger.warning(
                "状态库 %s 使用已记录的冷却时长 %ss（本次启动参数为 %ss）",
                self.path,
                stored,
                requested,
            )

    def _enable_wal(self) -> None:
        # 已经是 WAL 时不再执行写形式的 PRAGMA，避免重启时与其他 worker 的
        # 写事务抢锁。
        try:
            probe = self._connect(readonly=True)
            try:
                mode = str(probe.execute("PRAGMA journal_mode").fetchone()[0]).lower()
            finally:
                probe.close()
            if mode == "wal":
                return
        except sqlite3.Error:
            pass

        deadline = time.monotonic() + _WAL_RETRY_SECONDS
        last_error: sqlite3.OperationalError | None = None
        while True:
            connection = self._connect(readonly=False)
            try:
                mode = connection.execute("PRAGMA journal_mode = WAL").fetchone()[0]
                if str(mode).lower() == "wal":
                    return
                last_error = sqlite3.OperationalError(f"journal_mode={mode}")
            except sqlite3.OperationalError as exc:
                last_error = exc
            finally:
                connection.close()
            if time.monotonic() >= deadline:
                raise RuntimeError(
                    f"无法把演练状态库切换为 WAL 模式：{self.path}（{last_error}）"
                ) from last_error
            time.sleep(0.05)
