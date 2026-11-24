"""端到端验证：真实 gunicorn 双 worker + HTTP + 共享 SQLite 状态库。

用法（需要已安装 requirements.txt 的环境）：
    PYTHONPATH=. python3 tests/live_two_workers.py [--port 8123]

脚本会：
1. 用临时状态库以 `gunicorn --workers 2` 起服务；
2. 连续请求，确认响应头指纹落在两个不同 worker 进程上；
3. 并发让两个 worker 抢同一个上游的最后一个公网端口，确认只有一笔成功；
4. 一个 worker 关闭连接，另一个 worker 立即读状态，确认冷却已生效；
5. 杀掉服务、用同一个库重启，确认已提交演练继续、时钟和冷却都还在。
"""

from __future__ import annotations

import argparse
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def http(method: str, url: str, payload: dict | None = None) -> tuple[int, dict, dict]:
    data = json.dumps(payload).encode() if payload is not None else None
    request = urllib.request.Request(
        url,
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            return response.status, json.loads(response.read() or b"{}"), dict(response.headers)
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read() or b"{}"), dict(exc.headers)


def wait_ready(base: str, proc: subprocess.Popen, seconds: float = 30) -> None:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise SystemExit(f"gunicorn 提前退出：{proc.stderr.read() if proc.stderr else ''}")
        try:
            status, _, _ = http("GET", base + "/healthz")
            if status == 200:
                return
        except OSError:
            pass
        time.sleep(0.1)
    raise SystemExit("gunicorn 未在 30 秒内就绪")


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def start(base_port: int, db_path: str, env_extra: dict[str, str] | None = None) -> subprocess.Popen:
    env = dict(os.environ)
    env.update(
        {
            "NATLAB_DB_PATH": db_path,
            "PYTHONPATH": ROOT,
            "PYTHONUNBUFFERED": "1",
        }
    )
    if env_extra:
        env.update(env_extra)
    return subprocess.Popen(
        [
            os.path.join(ROOT, ".venv", "bin", "gunicorn"),
            "--bind",
            f"127.0.0.1:{base_port}",
            "--workers",
            "2",
            "--threads",
            "4",
            "--timeout",
            "60",
            "--log-level",
            "warning",
            "--access-logfile",
            "-",
            "wsgi:app",
        ],
        cwd=ROOT,
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )


def stop(proc: subprocess.Popen, sig=signal.SIGTERM) -> None:
    if proc.poll() is not None:
        return
    os.killpg(proc.pid, sig)
    try:
        proc.communicate(timeout=20)
    except subprocess.TimeoutExpired:
        os.killpg(proc.pid, signal.SIGKILL)
        proc.communicate(timeout=10)


def check(condition: bool, message: str) -> None:
    print(("ok - " if condition else "FAIL - ") + message)
    if not condition:
        raise SystemExit(1)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--port", type=int, default=0)
    args = parser.parse_args()

    tmpdir = tempfile.mkdtemp(prefix="natlab-live-")
    db_path = os.path.join(tmpdir, "state.sqlite3")
    port = args.port or free_port()
    base = f"http://127.0.0.1:{port}"
    proc = start(port, db_path)
    try:
        wait_ready(base, proc)

        status, body, _ = http(
            "POST",
            base + "/api/config",
            {"public_ip": "203.0.113.10", "port_min": 41000, "port_max": 41000},
        )
        check(status == 200, "配置公网出口 203.0.113.10:41000（容量 1）")

        # 1) 观察两个 worker 都在接请求。
        pids = set()
        for _ in range(40):
            _, _, headers = http("GET", base + "/api/state")
            pids.add(headers.get("X-Natlab-Worker"))
            if len(pids) == 2:
                break
        check(len(pids) == 2, f"两个 gunicorn worker 都在服务：{sorted(pids)}")

        # 2) 两个 HTTP 请求同时抢最后一个端口。
        payload = {
            "internal_ip": "10.0.0.21",
            "internal_port": 51515,
            "upstream_ip": "198.51.100.7",
            "upstream_port": 443,
        }
        with ThreadPoolExecutor(max_workers=8) as pool:
            responses = list(
                pool.map(
                    lambda _: http("POST", base + "/api/connections", payload),
                    range(8),
                )
            )
        wins = [item for item in responses if item[0] == 200]
        losses = [item for item in responses if item[0] == 409]
        check(len(wins) == 1, f"8 个并发建连里只有 1 笔成功（成功 {len(wins)}，409 {len(losses)}）")
        loser_codes = {item[1]["error"]["code"] for item in losses}
        check(loser_codes <= {"NO_PORT_AVAILABLE"}, f"失败原因统一为端口耗尽：{loser_codes}")
        connection = wins[0][1]["result"]
        check(connection["public"]["port"] == 41000, "成功的连接拿到唯一端口 41000")

        # 3) 关闭与冷却跨 worker 生效。
        status, closed, _ = http("POST", base + f"/api/connections/{connection['id']}/close")
        check(status == 200, "关闭连接成功")
        status, state, headers = http("GET", base + "/api/state")
        check(
            state["connections"] == [] and len(state["cooldowns"]) == 1,
            "另一个 worker 立刻看到“连接已关 + 冷却已登记”",
        )
        check(state["cooldowns"][0]["cooldown_until"] == 60, "冷却记录含解冻时刻 60s")

        # 4) 推进时钟并留下可恢复的已完成演练数据（冷却仍在进行中）。
        status, advanced, _ = http("POST", base + "/api/clock/advance", {"seconds": 30})
        check(status == 200 and advanced["snapshot"]["clock"]["now"] == 30, "推进演练时钟到 30s")
        status, blocked, _ = http("POST", base + "/api/connections", payload)
        check(
            status == 409 and blocked["error"]["details"]["cooling_count"] == 1,
            "冷却期内原上游仍拿不到最后一个端口（409，冷却 1）",
        )

        # 5) 另一个独立进程持着未提交的写事务时，HTTP 读状态不等锁，
        #    且只看到上次提交的完整状态。
        writer = subprocess.Popen(
            [sys.executable, "-I", os.path.join(ROOT, "tests", "worker_cli.py"), "hold-write", "live", "60"],
            env={**os.environ, "NATLAB_DB_PATH": db_path, "PYTHONPATH": ROOT},
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            cwd=ROOT,
        )
        try:
            ready = json.loads(writer.stdout.readline())
            check(ready.get("holding") is True, "辅助进程已持有未提交的写事务")
            started = time.monotonic()
            status, state, headers = http("GET", base + "/api/state")
            elapsed = time.monotonic() - started
            check(
                status == 200 and elapsed < 1.0,
                f"写事务未提交时 HTTP 查询 {elapsed*1000:.0f}ms 返回，未等锁",
            )
            check(
                state["clock"]["now"] == 30
                and state["summary"]["active_connections"] == 0
                and len(state["cooldowns"]) == 1,
                "查询读到上次提交的完整状态（未提交的 65000 不可见）",
            )
            check(
                65000 not in {c["public"]["port"] for c in state["connections"]},
                "未提交的连接行没有被读到",
            )
        finally:
            writer.kill()  # 模拟进程中途退出：未提交改动作废
            writer.wait(timeout=10)
        status, state, _ = http("GET", base + "/api/state")
        check(
            status == 200
            and state["clock"]["now"] == 30
            and len(state["cooldowns"]) == 1,
            "杀掉写者后已提交状态完好、无残留行",
        )
    finally:
        stop(proc)

    # 5) 重启（模拟两个 worker 全部退出后重新拉起），已提交状态继续。
    proc = start(port, db_path, {"NATLAB_COOLDOWN_SECONDS": "5"})
    try:
        wait_ready(base, proc)
        status, state, headers = http("GET", base + "/api/state")
        check(
            status == 200 and state["clock"]["now"] == 30,
            f"重启后演练时钟仍在 30s（实际 {state['clock']['now']}）",
        )
        check(
            state["clock"]["cooldown_seconds"] == 60,
            "重启后沿用库里的冷却时长 60s（不被 5s 环境变量覆盖）",
        )
        check(len(state["cooldowns"]) == 1, "重启后冷却记录仍在")
        # 新进程继续推进时钟，冷却到期释放，原上游拿到端口。
        status, advanced, _ = http("POST", base + "/api/clock/advance", {"seconds": 30})
        check(status == 200 and advanced["snapshot"]["cooldowns"] == [], "推进到 60s 后冷却释放")
        status, created, _ = http(
            "POST",
            base + "/api/connections",
            {
                "internal_ip": "10.0.0.22",
                "internal_port": 51516,
                "upstream_ip": "198.51.100.7",
                "upstream_port": 443,
            },
        )
        check(
            status == 200 and created["result"]["public"]["port"] == 41000,
            "重启后继续演练：原上游重新分到 41000",
        )
    finally:
        stop(proc)
        shutil.rmtree(tmpdir, ignore_errors=True)

    print("live two-worker: OK")
    return 0


if __name__ == "__main__":
    sys.exit(main())
