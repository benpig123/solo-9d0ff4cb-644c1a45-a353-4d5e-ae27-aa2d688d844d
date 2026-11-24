"""TCP NAT 演练台的核心状态机（SQLite 共享状态版）。

设计约束（与页面上的演练规则一一对应）：

* 公网端口按 (公网端口, 上游端点) 这一对键复用：不同上游端点可以落在同一个
  公网端口上；同一上游端点的多条连接必须拿到互不相同的公网端口。
* 连接关闭后，(公网端口, 原上游端点) 进入固定长度的冷却期，冷却期内不能再
  分配给该上游；其他上游不受影响。
* 所有时间都使用"演练时钟"（虚拟秒），不依赖真实时间，方便值班员推进和复现。
* 状态存放在 SQLite 中（见 natlab/db.py），多个 gunicorn worker 进程共享同一
  张表。跨进程原子性由 ``BEGIN IMMEDIATE`` 写事务提供：
  - 建连时在同一个写事务里扫描空闲端口并插入映射，两个进程同时抢最后一个
    端口只会有一笔成功（另一笔看到已提交的映射后退避/报耗尽）；
  - 关闭连接时删除映射和写入冷却记录在同一事务里提交，不存在“关了没冷却”
    或“冷却了但连接还在”的中间状态；
  - 查询走只读事务（WAL 快照），无需等待写锁，读到的永远是上次已提交的完整
    状态；
  - 未提交的写事务在进程退出时由 SQLite 回滚，已提交的演练数据继续可用。
"""

from __future__ import annotations

import ipaddress
from dataclasses import dataclass
from typing import Any

from .db import Database

COOLDOWN_SECONDS = 60
MIN_PORT = 1
MAX_PORT = 65535


def format_elapsed(seconds: int) -> str:
    """把演练秒数格式化为 T+[Nd ]HH:MM:SS。"""

    days, rest = divmod(seconds, 86400)
    hours, rest = divmod(rest, 3600)
    minutes, secs = divmod(rest, 60)
    if days:
        return f"T+{days}d {hours:02d}:{minutes:02d}:{secs:02d}"
    return f"T+{hours:02d}:{minutes:02d}:{secs:02d}"


def format_host_port(ip: str, port: int) -> str:
    """IPv6 地址加方括号，避免 ip:port 产生歧义。"""

    return f"[{ip}]:{port}" if ":" in ip else f"{ip}:{port}"


class NatError(Exception):
    """可安全返回给页面的业务错误。"""

    def __init__(
        self,
        code: str,
        message: str,
        *,
        status: int = 400,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.message = message
        self.status = status
        self.details = details or {}

    def to_dict(self) -> dict[str, Any]:
        return {"code": self.code, "message": self.message, "details": self.details}


def _is_ascii_digits(text: str) -> bool:
    """只接受 ASCII 数字，避免全角数字等 Unicode 数字被 int() 悄悄接受。"""

    return bool(text) and all("0" <= char <= "9" for char in text)


def _parse_ip(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value.strip():
        raise NatError("INVALID_INPUT", f"{field}必须是有效的 IP 地址", details={"field": field})
    try:
        # str() 会做压缩/规范化，后续匹配使用同一规范形式。
        return str(ipaddress.ip_address(value.strip()))
    except ValueError as exc:
        raise NatError(
            "INVALID_INPUT",
            f"{field}“{value.strip()}”不是有效的 IP 地址",
            details={"field": field},
        ) from exc


def _parse_port(value: Any, field: str) -> int:
    port: int | None = None
    if isinstance(value, bool):
        port = None
    elif isinstance(value, int):
        port = value
    elif isinstance(value, float) and value.is_integer():
        port = int(value)
    elif isinstance(value, str) and _is_ascii_digits(value.strip()):
        port = int(value.strip())
    if port is None or not MIN_PORT <= port <= MAX_PORT:
        raise NatError(
            "INVALID_INPUT",
            f"{field}必须是 {MIN_PORT}-{MAX_PORT} 之间的整数",
            details={"field": field},
        )
    return port


def _parse_seconds(value: Any, field: str = "推进秒数") -> int:
    amount: int | None = None
    if isinstance(value, bool):
        amount = None
    elif isinstance(value, int):
        amount = value
    elif isinstance(value, float) and value.is_integer():
        amount = int(value)
    elif isinstance(value, str):
        text = value.strip()
        if _is_ascii_digits(text):
            amount = int(text)
    if amount is None or amount < 0:
        raise NatError(
            "INVALID_INPUT",
            f"{field}必须是非负整数秒",
            details={"field": field},
        )
    return amount


@dataclass(frozen=True)
class Endpoint:
    ip: str
    port: int

    @property
    def label(self) -> str:
        return format_host_port(self.ip, self.port)

    def to_dict(self) -> dict[str, Any]:
        return {"ip": self.ip, "port": self.port, "label": self.label}


@dataclass(frozen=True)
class PublicConfig:
    public_ip: str
    port_min: int
    port_max: int

    @property
    def size(self) -> int:
        return self.port_max - self.port_min + 1

    def to_dict(self) -> dict[str, Any]:
        return {
            "public_ip": self.public_ip,
            "port_min": self.port_min,
            "port_max": self.port_max,
            "size": self.size,
            "label": f"{self.public_ip}:{self.port_min}-{self.port_max}",
        }


@dataclass(frozen=True)
class Connection:
    id: int
    internal: Endpoint
    upstream: Endpoint
    public_port: int
    created_at: int


@dataclass(frozen=True)
class Cooldown:
    public_port: int
    upstream: Endpoint
    internal: Endpoint
    connection_id: int
    closed_at: int
    until: int


class NatTable:
    """单个演练会话的 NAT 映射表，状态存放在 SQLite。

    ``database`` 可注入已打开的 :class:`~natlab.db.Database`（测试用）；
    ``db_path`` 指向两个 worker 共用的状态库文件；都不给时每个实例使用
    自己的临时库，行为等同旧版的内存表。
    """

    def __init__(
        self,
        *,
        cooldown_seconds: int = COOLDOWN_SECONDS,
        start_at: int = 0,
        db_path: str | None = None,
        database: Database | None = None,
    ) -> None:
        if cooldown_seconds < 0:
            raise ValueError("cooldown_seconds 不能为负数")
        if isinstance(start_at, bool) or not isinstance(start_at, int) or start_at < 0:
            raise ValueError("start_at 必须是非负整数")
        if database is not None and db_path is not None:
            raise ValueError("database 与 db_path 只能二选一")
        self._db = database or Database(
            db_path, cooldown_seconds=cooldown_seconds, start_at=start_at
        )
        # 以状态库中记录为准：两个 worker 从同一库读出同一个冷却时长。
        self.cooldown_seconds = self._db.cooldown_seconds

    @property
    def db_path(self) -> str:
        return self._db.path

    # ------------------------------------------------------------------ 配置与时钟

    def configure(
        self,
        public_ip: Any,
        port_min: Any,
        port_max: Any,
        *,
        replace: bool = False,
    ) -> dict[str, Any]:
        """设置公网 IP 与端口范围。

        已有演练数据（活动连接或未到期冷却）时默认拒绝修改，防止已有映射
        失去公网地址语义；replace=True 会先清空演练数据。
        """

        config = PublicConfig(
            _parse_ip(public_ip, "公网 IP"),
            _parse_port(port_min, "起始端口"),
            _parse_port(port_max, "结束端口"),
        )
        if config.port_min > config.port_max:
            raise NatError(
                "INVALID_RANGE",
                f"起始端口 {config.port_min} 不能大于结束端口 {config.port_max}",
                details={"field": "port_min"},
            )

        with self._db.write() as conn:
            now = self._now(conn)
            self._prune_expired(conn, now)
            current = self._config(conn)
            changed = config != current
            active, cooling = self._state_counts(conn)
            if changed and (active or cooling) and not replace:
                raise NatError(
                    "CONFIG_LOCKED",
                    "当前存在演练数据，修改公网配置前请先清空演练数据",
                    status=409,
                    details={"active_connections": active, "cooldowns": cooling},
                )
            if replace or (changed and not (active or cooling)):
                # 没有存活映射时顺带清掉已过期冷却，得到干净会话；序号保持
                # 单调递增，避免清空后用旧编号误关新连接。
                conn.execute("DELETE FROM connections")
                conn.execute("DELETE FROM cooldowns")
            conn.execute(
                "UPDATE meta SET public_ip = ?, port_min = ?, port_max = ? WHERE id = 1",
                (config.public_ip, config.port_min, config.port_max),
            )
            return {"config": config.to_dict(), "changed": changed}

    def reset(self) -> dict[str, Any]:
        """清空连接与冷却，保留公网配置和演练时钟。"""

        with self._db.write() as conn:
            removed = sum(self._state_counts(conn))
            conn.execute("DELETE FROM connections")
            conn.execute("DELETE FROM cooldowns")
            return {"removed": removed}

    def advance(self, seconds: Any) -> dict[str, Any]:
        """推进演练时钟并清理已到期冷却。"""

        amount = _parse_seconds(seconds)
        with self._db.write() as conn:
            now = self._now(conn) + amount
            conn.execute("UPDATE meta SET now = ? WHERE id = 1", (now,))
            expired = self._prune_expired(conn, now)
            return {
                "advanced_seconds": amount,
                "now": now,
                "now_label": format_elapsed(now),
                "expired_cooldowns": expired,
            }

    # ------------------------------------------------------------------ 建连与关闭

    def open_connection(
        self,
        internal_ip: Any,
        internal_port: Any,
        upstream_ip: Any,
        upstream_port: Any,
    ) -> dict[str, Any]:
        """模拟内网端点向指定上游发起连接，返回分到的公网端口。

        整个“扫描空闲端口 + 插入映射 + 递增序号”在同一个 IMMEDIATE 写事务
        内完成；跨进程同时申请最后一个公网端口时只有一笔能提交，另一笔在
        锁释放后看到已占用的端口并继续找下一个（或报耗尽）。
        """

        with self._db.write() as conn:
            config = self._require_config(conn)
            internal = Endpoint(
                _parse_ip(internal_ip, "内网 IP"),
                _parse_port(internal_port, "内网端口"),
            )
            upstream = Endpoint(
                _parse_ip(upstream_ip, "上游 IP"),
                _parse_port(upstream_port, "上游端口"),
            )
            now = self._now(conn)
            self._prune_expired(conn, now)

            blocked = self._blocked_ports(conn, upstream)
            for port in range(config.port_min, config.port_max + 1):
                if port not in blocked:
                    seq = self._next_seq(conn)
                    conn.execute(
                        """
                        INSERT INTO connections
                            (id, internal_ip, internal_port, upstream_ip,
                             upstream_port, public_port, created_at)
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            seq,
                            internal.ip,
                            internal.port,
                            upstream.ip,
                            upstream.port,
                            port,
                            now,
                        ),
                    )
                    connection = Connection(
                        id=seq,
                        internal=internal,
                        upstream=upstream,
                        public_port=port,
                        created_at=now,
                    )
                    return self._connection_dict(connection, config, now)

            raise self._exhausted_error(conn, upstream, config)

    def close_connection(self, connection_id: Any) -> dict[str, Any]:
        """关闭连接，并让 (公网端口, 原上游) 进入冷却。

        删除连接与写入冷却记录在同一个写事务里提交，两个效果要么都生效，
        要么都不生效。
        """

        if isinstance(connection_id, bool):
            raise NatError("INVALID_INPUT", "连接编号必须是整数")
        if isinstance(connection_id, int):
            conn_id = connection_id
        elif isinstance(connection_id, str) and _is_ascii_digits(connection_id.strip()):
            conn_id = int(connection_id.strip())
        elif isinstance(connection_id, float) and connection_id.is_integer():
            conn_id = int(connection_id)
        else:
            raise NatError("INVALID_INPUT", "连接编号必须是整数")

        with self._db.write() as conn:
            config = self._config(conn)
            now = self._now(conn)
            self._prune_expired(conn, now)
            row = conn.execute(
                "SELECT * FROM connections WHERE id = ?", (conn_id,)
            ).fetchone()
            if row is None:
                raise NatError("CONNECTION_NOT_FOUND", "连接不存在或已经关闭", status=404)

            connection = self._row_connection(row)
            closed = self._connection_dict(connection, config, now)
            conn.execute("DELETE FROM connections WHERE id = ?", (conn_id,))
            cooldown = Cooldown(
                public_port=connection.public_port,
                upstream=connection.upstream,
                internal=connection.internal,
                connection_id=connection.id,
                closed_at=now,
                until=now + self.cooldown_seconds,
            )
            conn.execute(
                """
                INSERT INTO cooldowns
                    (public_port, upstream_ip, upstream_port, internal_ip,
                     internal_port, connection_id, closed_at, until)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (public_port, upstream_ip, upstream_port) DO UPDATE SET
                    internal_ip = excluded.internal_ip,
                    internal_port = excluded.internal_port,
                    connection_id = excluded.connection_id,
                    closed_at = excluded.closed_at,
                    until = excluded.until
                """,
                (
                    cooldown.public_port,
                    cooldown.upstream.ip,
                    cooldown.upstream.port,
                    cooldown.internal.ip,
                    cooldown.internal.port,
                    cooldown.connection_id,
                    cooldown.closed_at,
                    cooldown.until,
                ),
            )
            return {
                "closed": closed,
                "cooldown": self._cooldown_dict(cooldown, config, now),
            }

    # ------------------------------------------------------------------ 回包模拟

    def simulate_reply(
        self,
        upstream_ip: Any,
        upstream_port: Any,
        public_port: Any,
    ) -> dict[str, Any]:
        """模拟上游向公网端口回包，返回送达的内网端点或丢弃原因。"""

        with self._db.read() as conn:
            config = self._require_config(conn)
            upstream = Endpoint(
                _parse_ip(upstream_ip, "上游 IP"),
                _parse_port(upstream_port, "上游端口"),
            )
            port = _parse_port(public_port, "公网端口")
            now = self._now(conn)
            base: dict[str, Any] = {
                "public": {
                    "ip": config.public_ip,
                    "port": port,
                    "label": format_host_port(config.public_ip, port),
                },
                "upstream": upstream.to_dict(),
                "at": now,
                "at_label": format_elapsed(now),
            }

            row = conn.execute(
                """
                SELECT * FROM connections
                WHERE public_port = ? AND upstream_ip = ? AND upstream_port = ?
                """,
                (port, upstream.ip, upstream.port),
            ).fetchone()
            if row is not None:
                connection = self._row_connection(row)
                return {
                    "outcome": "delivered",
                    "connection_id": connection.id,
                    "internal": connection.internal.to_dict(),
                    **base,
                }

            cooldown_row = conn.execute(
                """
                SELECT * FROM cooldowns
                WHERE public_port = ? AND upstream_ip = ? AND upstream_port = ?
                  AND until > ?
                """,
                (port, upstream.ip, upstream.port, now),
            ).fetchone()
            if cooldown_row is not None:
                cooldown = self._row_cooldown(cooldown_row)
                remaining = max(0, cooldown.until - now)
                return {
                    "outcome": "dropped",
                    "reason_code": "COOLDOWN_LATE",
                    "reason": (
                        f"公网端口 {port} 与原上游 {upstream.label} 的映射仍在冷却"
                        f"（剩余 {remaining} 秒），迟包已丢弃"
                    ),
                    "original_internal": cooldown.internal.to_dict(),
                    "connection_id": cooldown.connection_id,
                    "closed_at": cooldown.closed_at,
                    "closed_at_label": format_elapsed(cooldown.closed_at),
                    "cooldown_until": cooldown.until,
                    "cooldown_until_label": format_elapsed(cooldown.until),
                    "remaining_seconds": remaining,
                    **base,
                }

            if not config.port_min <= port <= config.port_max:
                return {
                    "outcome": "dropped",
                    "reason_code": "PORT_OUT_OF_RANGE",
                    "reason": (
                        f"公网端口 {port} 不在配置范围 "
                        f"{config.port_min}-{config.port_max} 内，回包已丢弃"
                    ),
                    "port_min": config.port_min,
                    "port_max": config.port_max,
                    **base,
                }

            other_upstreams = self._port_owners(conn, port)
            cooling_upstreams = [
                cooldown.upstream for cooldown in self._port_cooldowns(conn, port, now)
            ]
            if other_upstreams:
                labels = "、".join(endpoint.label for endpoint in other_upstreams)
                return {
                    "outcome": "dropped",
                    "reason_code": "UPSTREAM_MISMATCH",
                    "reason": (
                        f"公网端口 {port} 当前映射到上游 {labels}，"
                        f"与来源 {upstream.label} 不匹配，回包已丢弃"
                    ),
                    "current_upstreams": [endpoint.to_dict() for endpoint in other_upstreams],
                    "cooling_upstreams": [endpoint.to_dict() for endpoint in cooling_upstreams],
                    **base,
                }

            if cooling_upstreams:
                labels = "、".join(endpoint.label for endpoint in cooling_upstreams)
                return {
                    "outcome": "dropped",
                    "reason_code": "NO_MAPPING",
                    "reason": (
                        f"公网端口 {port} 没有与上游 {upstream.label} 的映射；"
                        f"该端口正为上游 {labels} 冷却，与本回包来源无关"
                    ),
                    "cooling_upstreams": [endpoint.to_dict() for endpoint in cooling_upstreams],
                    **base,
                }

            return {
                "outcome": "dropped",
                "reason_code": "NO_MAPPING",
                "reason": (
                    f"公网端口 {port} 上不存在与上游 {upstream.label} 的映射"
                    "（从未分配，或冷却已经结束）"
                ),
                **base,
            }

    # ------------------------------------------------------------------ 快照

    def snapshot(self) -> dict[str, Any]:
        """只读快照：不取写锁、不清库，读到的总是上次已提交的完整状态。"""

        with self._db.read() as conn:
            config = self._config(conn)
            now = self._now(conn)
            connections = [
                self._row_connection(row)
                for row in conn.execute(
                    """
                    SELECT * FROM connections
                    ORDER BY public_port, upstream_ip, upstream_port, id
                    """
                )
            ]
            cooldowns = [
                self._row_cooldown(row)
                for row in conn.execute(
                    """
                    SELECT * FROM cooldowns WHERE until > ?
                    ORDER BY until, public_port, upstream_ip, upstream_port
                    """,
                    (now,),
                )
            ]
            return self._snapshot(config, now, connections, cooldowns)

    def _snapshot(
        self,
        config: PublicConfig | None,
        now: int,
        connections: list[Connection],
        cooldowns: list[Cooldown],
    ) -> dict[str, Any]:
        upstreams = sorted(
            {connection.upstream for connection in connections}
            | {cooldown.upstream for cooldown in cooldowns},
            key=lambda endpoint: (endpoint.ip, endpoint.port),
        )
        upstream_summaries = []
        for upstream in upstreams:
            active_ports = sorted(
                connection.public_port
                for connection in connections
                if connection.upstream == upstream
            )
            cooling_ports = sorted(
                cooldown.public_port
                for cooldown in cooldowns
                if cooldown.upstream == upstream
            )
            blocked = len(active_ports) + len(cooling_ports)
            capacity = config.size if config is not None else 0
            upstream_summaries.append(
                {
                    "upstream": upstream.to_dict(),
                    "active_count": len(active_ports),
                    "cooling_count": len(cooling_ports),
                    "blocked_count": blocked,
                    "available_count": max(0, capacity - blocked),
                    "capacity": capacity,
                    "active_ports": active_ports,
                    "cooling_ports": cooling_ports,
                    "exhausted": config is not None and blocked >= capacity,
                }
            )

        return {
            "config": config.to_dict() if config is not None else None,
            "clock": {
                "now": now,
                "label": format_elapsed(now),
                "cooldown_seconds": self.cooldown_seconds,
            },
            "connections": [
                self._connection_dict(connection, config, now) for connection in connections
            ],
            "cooldowns": [
                self._cooldown_dict(cooldown, config, now) for cooldown in cooldowns
            ],
            "upstreams": upstream_summaries,
            "summary": {
                "active_connections": len(connections),
                "cooldowns": len(cooldowns),
                "upstreams": len(upstream_summaries),
            },
        }

    # ------------------------------------------------------------------ 行/字典转换

    def _connection_dict(
        self,
        connection: Connection,
        config: PublicConfig | None,
        now: int,
    ) -> dict[str, Any]:
        public = None
        if config is not None:
            public = {
                "ip": config.public_ip,
                "port": connection.public_port,
                "label": format_host_port(config.public_ip, connection.public_port),
            }
        return {
            "id": connection.id,
            "internal": connection.internal.to_dict(),
            "upstream": connection.upstream.to_dict(),
            "public": public,
            "created_at": connection.created_at,
            "created_label": format_elapsed(connection.created_at),
            "age_seconds": now - connection.created_at,
        }

    def _cooldown_dict(
        self,
        cooldown: Cooldown,
        config: PublicConfig | None,
        now: int,
    ) -> dict[str, Any]:
        public = None
        if config is not None:
            public = {
                "ip": config.public_ip,
                "port": cooldown.public_port,
                "label": format_host_port(config.public_ip, cooldown.public_port),
            }
        return {
            "public": public,
            "public_port": cooldown.public_port,
            "upstream": cooldown.upstream.to_dict(),
            "internal": cooldown.internal.to_dict(),
            "connection_id": cooldown.connection_id,
            "closed_at": cooldown.closed_at,
            "closed_at_label": format_elapsed(cooldown.closed_at),
            "cooldown_until": cooldown.until,
            "cooldown_until_label": format_elapsed(cooldown.until),
            "remaining_seconds": max(0, cooldown.until - now),
        }

    @staticmethod
    def _row_connection(row: Any) -> Connection:
        return Connection(
            id=int(row["id"]),
            internal=Endpoint(row["internal_ip"], int(row["internal_port"])),
            upstream=Endpoint(row["upstream_ip"], int(row["upstream_port"])),
            public_port=int(row["public_port"]),
            created_at=int(row["created_at"]),
        )

    @staticmethod
    def _row_cooldown(row: Any) -> Cooldown:
        return Cooldown(
            public_port=int(row["public_port"]),
            upstream=Endpoint(row["upstream_ip"], int(row["upstream_port"])),
            internal=Endpoint(row["internal_ip"], int(row["internal_port"])),
            connection_id=int(row["connection_id"]),
            closed_at=int(row["closed_at"]),
            until=int(row["until"]),
        )

    # ------------------------------------------------------------------ 查询工具

    @staticmethod
    def _now(conn: Any) -> int:
        row = conn.execute("SELECT now FROM meta WHERE id = 1").fetchone()
        return int(row[0])

    @staticmethod
    def _next_seq(conn: Any) -> int:
        conn.execute("UPDATE meta SET seq = seq + 1 WHERE id = 1")
        row = conn.execute("SELECT seq FROM meta WHERE id = 1").fetchone()
        return int(row[0])

    @staticmethod
    def _config(conn: Any) -> PublicConfig | None:
        row = conn.execute(
            "SELECT public_ip, port_min, port_max FROM meta WHERE id = 1"
        ).fetchone()
        if row["public_ip"] is None:
            return None
        return PublicConfig(
            row["public_ip"], int(row["port_min"]), int(row["port_max"])
        )

    def _require_config(self, conn: Any) -> PublicConfig:
        config = self._config(conn)
        if config is None:
            raise NatError(
                "CONFIG_MISSING",
                "请先设置公网 IP 与端口范围",
                status=409,
            )
        return config

    @staticmethod
    def _state_counts(conn: Any) -> tuple[int, int]:
        active = conn.execute("SELECT COUNT(*) FROM connections").fetchone()[0]
        cooling = conn.execute("SELECT COUNT(*) FROM cooldowns").fetchone()[0]
        return int(active), int(cooling)

    @staticmethod
    def _prune_expired(conn: Any, now: int) -> int:
        cursor = conn.execute("DELETE FROM cooldowns WHERE until <= ?", (now,))
        return max(0, cursor.rowcount)

    @staticmethod
    def _blocked_ports(conn: Any, upstream: Endpoint) -> set[int]:
        rows = conn.execute(
            """
            SELECT public_port FROM connections
            WHERE upstream_ip = ? AND upstream_port = ?
            UNION
            SELECT public_port FROM cooldowns
            WHERE upstream_ip = ? AND upstream_port = ?
            """,
            (upstream.ip, upstream.port, upstream.ip, upstream.port),
        )
        return {int(row[0]) for row in rows}

    @staticmethod
    def _port_owners(conn: Any, port: int) -> list[Endpoint]:
        rows = conn.execute(
            "SELECT DISTINCT upstream_ip, upstream_port FROM connections WHERE public_port = ?",
            (port,),
        )
        return sorted(
            (Endpoint(row["upstream_ip"], int(row["upstream_port"])) for row in rows),
            key=lambda endpoint: (endpoint.ip, endpoint.port),
        )

    @staticmethod
    def _port_cooldowns(conn: Any, port: int, now: int) -> list[Cooldown]:
        rows = conn.execute(
            "SELECT * FROM cooldowns WHERE public_port = ? AND until > ?",
            (port, now),
        )
        return sorted(
            (NatTable._row_cooldown(row) for row in rows),
            key=lambda item: (item.upstream.ip, item.upstream.port),
        )

    def _exhausted_error(
        self,
        conn: Any,
        upstream: Endpoint,
        config: PublicConfig,
    ) -> NatError:
        active_ports = sorted(
            int(row[0])
            for row in conn.execute(
                """
                SELECT public_port FROM connections
                WHERE upstream_ip = ? AND upstream_port = ?
                """,
                (upstream.ip, upstream.port),
            )
        )
        cooling_ports = sorted(
            int(row[0])
            for row in conn.execute(
                """
                SELECT public_port FROM cooldowns
                WHERE upstream_ip = ? AND upstream_port = ?
                """,
                (upstream.ip, upstream.port),
            )
        )
        blocked = len(active_ports) + len(cooling_ports)
        return NatError(
            "NO_PORT_AVAILABLE",
            (
                f"上游 {upstream.label} 的公网端口已耗尽：在用 {len(active_ports)} 个，"
                f"冷却 {len(cooling_ports)} 个（范围 {config.port_min}-{config.port_max}，"
                f"共 {config.size} 个）"
            ),
            status=409,
            details={
                "upstream": upstream.to_dict(),
                "port_min": config.port_min,
                "port_max": config.port_max,
                "capacity": config.size,
                "active_count": len(active_ports),
                "cooling_count": len(cooling_ports),
                "blocked_count": blocked,
                "active_ports": active_ports,
                "cooling_ports": cooling_ports,
                "hint": "推进演练时钟待冷却结束后重试，或扩大公网端口范围",
            },
        )
