"""跨进程一致性测试（不是线程并发，而是真正的两个 Python 进程）。

覆盖任务要求的四件事：
1. 两个进程同时给同一上游申请最后一个公网端口，只有一笔建连成功；
2. 关闭连接与登记冷却在同一个事务里，跨进程可见且不可分割；
3. 一个进程的写事务尚未提交时，另一进程的 /api/state 无需等待，读到的是
   上次提交的完整状态；
4. 进程中途退出：已提交的演练可继续，未提交的改动不生效。

用法：
    PYTHONPATH=. python3 -m unittest tests.test_multiprocess -v
"""

from __future__ import annotations

import json
import os
import select
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import textwrap
import time
import unittest

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)
WORKER = os.path.join(HERE, "worker_cli.py")


def make_env(db_path: str) -> dict[str, str]:
    env = dict(os.environ)
    env["NATLAB_DB_PATH"] = db_path
    env["PYTHONPATH"] = ROOT + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    env["PYTHONUNBUFFERED"] = "1"
    return env


def run_worker(env, *args: str, timeout: float = 30) -> dict:
    proc = subprocess.run(
        [sys.executable, "-I", WORKER, *args],
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout,
        cwd=ROOT,
    )
    lines = [line for line in proc.stdout.splitlines() if line.strip()]
    if not lines:
        raise AssertionError(
            f"worker {args} 没有输出：rc={proc.returncode}\nstderr={proc.stderr}"
        )
    return json.loads(lines[-1])


def start_worker(env, *args: str) -> subprocess.Popen:
    return subprocess.Popen(
        [sys.executable, "-I", WORKER, *args],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        cwd=ROOT,
    )


def read_line(proc: subprocess.Popen, timeout: float = 30) -> dict:
    assert proc.stdout is not None
    ready, _, _ = select.select([proc.stdout], [], [], timeout)
    if not ready:
        proc.kill()
        stderr = proc.stderr.read() if proc.stderr else ""
        raise AssertionError(f"等待子进程输出超时；stderr={stderr}")
    line = proc.stdout.readline()
    if not line:
        stderr = proc.stderr.read() if proc.stderr else ""
        raise AssertionError(f"子进程提前退出；stderr={stderr}")
    return json.loads(line)


class SharedStateTestCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = tempfile.mkdtemp(prefix="natlab-mp-")
        self.addCleanup(shutil.rmtree, self.tmpdir, ignore_errors=True)
        self.db_path = os.path.join(self.tmpdir, "state.sqlite3")
        self.env = make_env(self.db_path)
        init = run_worker(self.env, "init")
        self.assertTrue(init["ok"], init)
        self.configure()
        self.procs: list[subprocess.Popen] = []

    def configure(self, port_min: int = 40000, port_max: int = 40009) -> None:
        from natlab import create_app

        app = create_app(db_path=self.db_path)
        client = app.test_client()
        response = client.post(
            "/api/config",
            json={"public_ip": "203.0.113.10", "port_min": port_min, "port_max": port_max},
        )
        self.assertEqual(response.status_code, 200, response.get_data(as_text=True))
    def app_client(self):
        from natlab import create_app

        return create_app(db_path=self.db_path).test_client()

    def spawn(self, *args: str) -> subprocess.Popen:
        proc = start_worker(self.env, *args)
        self.procs.append(proc)
        self.addCleanup(self._reap, proc)
        return proc

    @staticmethod
    def _reap(proc: subprocess.Popen) -> None:
        if proc.poll() is None:
            proc.kill()
        proc.wait(timeout=10)
        for stream in (proc.stdout, proc.stderr):
            if stream is not None:
                stream.close()

    def snapshot(self) -> dict:
        return run_worker(self.env, "snapshot")["snapshot"]


class LastPortRaceTests(SharedStateTestCase):
    def test_last_public_port_goes_to_exactly_one_process(self):
        self.configure(port_min=40000, port_max=40000)  # 容量 1

        # 两个真实进程 + 网桥屏障，尽量让两端在同一瞬间执行 INSERT。
        script = textwrap.dedent(
            f"""
            import json, os, sys
            sys.path.insert(0, {ROOT!r})
            from natlab.core import NatError, NatTable
            if len(sys.argv) > 1 and sys.argv[1] == "child":
                gate = sys.argv[2]
                # 先各自打开状态库（会执行一次 WAL 检查），再一起等屏障释放。
                table = NatTable(db_path=os.environ["NATLAB_DB_PATH"])
                with open(gate + ".ready." + str(os.getpid()), "w") as fh:
                    fh.write("1")
                while not os.path.exists(gate):
                    pass
                try:
                    conn = table.open_connection("10.0.0.21", 51515, "198.51.100.7", 443)
                    print(json.dumps({{"ok": True, "connection": conn}}), flush=True)
                except NatError as exc:
                    print(json.dumps({{"ok": False, "error": exc.to_dict()}}), flush=True)
            """
        )
        script_path = os.path.join(self.tmpdir, "race_child.py")
        with open(script_path, "w", encoding="utf-8") as fh:
            fh.write(script)
        gate = os.path.join(self.tmpdir, "gate")

        procs = [
            subprocess.Popen(
                [sys.executable, "-I", script_path, "child", gate],
                env=self.env,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                cwd=ROOT,
            )
            for _ in range(2)
        ]
        for proc in procs:
            self.addCleanup(self._reap, proc)
        # 等两个子进程都打开好库并声明就绪。
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            ready = [name for name in os.listdir(self.tmpdir) if ".ready." in name]
            if len(ready) >= 2:
                break
            time.sleep(0.01)
        else:
            self.fail("两个竞态子进程未在 30 秒内就绪")

        open(gate, "w").close()  # 同一瞬间放行
        outputs = [json.loads(proc.communicate(timeout=60)[0].strip().splitlines()[-1]) for proc in procs]

        winners = [item for item in outputs if item["ok"]]
        losers = [item for item in outputs if not item["ok"]]
        self.assertEqual(len(winners), 1, outputs)
        self.assertEqual(len(losers), 1, outputs)
        self.assertEqual(losers[0]["error"]["code"], "NO_PORT_AVAILABLE")
        self.assertEqual(winners[0]["connection"]["public"]["port"], 40000)

        # 库里只有一笔，且是赢家那一笔。
        snapshot = self.snapshot()
        self.assertEqual(snapshot["summary"]["active_connections"], 1)
        self.assertEqual(snapshot["connections"][0]["public"]["port"], 40000)
        self.assertEqual(snapshot["connections"][0]["id"], winners[0]["connection"]["id"])

    def test_parallel_opens_from_two_processes_never_collide(self):
        self.configure(port_min=40000, port_max=40039)  # 容量 40
        procs = [self.spawn("open", f"10.7.0.{i}", "198.51.100.7", "443") for i in range(40)]
        results = []
        for proc in procs:
            stdout, stderr = proc.communicate(timeout=120)
            self.assertEqual(proc.returncode, 0, stderr)
            results.append(json.loads(stdout.strip().splitlines()[-1]))
        self.assertTrue(all(item["ok"] for item in results))
        ports = {item["connection"]["public"]["port"] for item in results}
        ids = {item["connection"]["id"] for item in results}
        self.assertEqual(ports, set(range(40000, 40040)))
        self.assertEqual(len(ids), 40)
        self.assertEqual(self.snapshot()["summary"]["active_connections"], 40)


class CloseIsAtomicTests(SharedStateTestCase):
    def test_close_registers_cooldown_in_same_commit_across_processes(self):
        opened = run_worker(self.env, "open", "10.0.0.21", "198.51.100.7", "443")
        self.assertTrue(opened["ok"], opened)
        connection_id = opened["connection"]["id"]
        port = opened["connection"]["public"]["port"]

        # 进程 A 关闭连接；进程 B（另一个真实进程）立刻读快照。
        closed = run_worker(self.env, "close", str(connection_id))
        self.assertTrue(closed["ok"], closed)
        self.assertEqual(closed["result"]["cooldown"]["public_port"], port)

        snapshot = self.snapshot()
        self.assertEqual(snapshot["connections"], [])
        self.assertEqual(len(snapshot["cooldowns"]), 1)
        self.assertEqual(snapshot["cooldowns"][0]["public_port"], port)
        self.assertEqual(snapshot["cooldowns"][0]["remaining_seconds"], 60)

        # 另一个进程看不到“已关闭但未冷却”的窗口：再尝试关闭同一连接 404，
        # 且用原上游申请端口不会拿到冷却中的端口。
        again = run_worker(self.env, "close", str(connection_id))
        self.assertFalse(again["ok"])
        self.assertEqual(again["error"]["code"], "CONNECTION_NOT_FOUND")

        # 同一上游的新连接拿不到冷却中的端口，换到下一个端口。
        replacement = run_worker(self.env, "open", "10.0.0.22", "198.51.100.7", "443")
        self.assertTrue(replacement["ok"], replacement)
        self.assertNotEqual(replacement["connection"]["public"]["port"], port)
        # 另一个上游立刻可以用这个端口。
        other = run_worker(self.env, "open", "10.0.0.23", "198.51.100.8", "443")
        self.assertTrue(other["ok"], other)
        self.assertEqual(other["connection"]["public"]["port"], port)

        # 推进时钟到期后，进程清掉冷却，原上游重新拿到这个端口。
        run_worker(self.env, "advance", "60")
        reopened = run_worker(self.env, "open", "10.0.0.24", "198.51.100.7", "443")
        self.assertTrue(reopened["ok"], reopened)
        self.assertEqual(reopened["connection"]["public"]["port"], port)


class ReadWithoutWaitingTests(SharedStateTestCase):
    def test_reads_return_last_commit_while_writer_holds_transaction(self):
        first = run_worker(self.env, "open", "10.0.0.21", "198.51.100.7", "443")
        self.assertTrue(first["ok"], first)
        before = self.snapshot()
        self.assertEqual(before["summary"]["active_connections"], 1)

        # 进程 B：开一个写事务（BEGIN IMMEDIATE），插入一行但一直不提交。
        writer = self.spawn("hold-write", "probe", "60")
        ready = read_line(writer)
        self.assertTrue(ready["holding"], ready)

        # 进程 A 视角：/api/state 必须立即返回，且内容仍是上次提交的完整状态。
        started = time.monotonic()
        client = self.app_client()
        response = client.get("/api/state")
        elapsed = time.monotonic() - started
        self.assertEqual(response.status_code, 200)
        self.assertLess(elapsed, 1.0, f"只读查询被写事务阻塞了 {elapsed:.2f}s")
        body = response.get_json()
        self.assertEqual(body["summary"]["active_connections"], 1)
        self.assertEqual(
            {c["id"] for c in body["connections"]},
            {first["connection"]["id"]},
        )
        # 未提交的 65000 端口的行绝不可见。
        self.assertNotIn(65000, {c["public"]["port"] for c in body["connections"]})
        self.assertEqual(body["summary"]["cooldowns"], len(before["cooldowns"]))

        # 另一个独立进程直接查库也是同样结论，并且没有被锁卡住。
        started = time.monotonic()
        other = run_worker(self.env, "snapshot")
        self.assertLess(time.monotonic() - started, 5.0)
        self.assertEqual(other["snapshot"]["summary"]["active_connections"], 1)

        # 写事务进行中的新请求（写）会排队，直到写者退出。
        writer.kill()  # 模拟崩溃：未提交的事务直接丢弃
        writer.wait(timeout=10)
        self.assertEqual(writer.returncode, -signal.SIGKILL)

        after = self.snapshot()
        self.assertEqual(after["summary"]["active_connections"], 1)
        self.assertNotIn(65000, {c["public"]["port"] for c in after["connections"]})


class CrashRecoveryTests(SharedStateTestCase):
    def test_committed_work_survives_crash_and_uncommitted_work_vanishes(self):
        committed = run_worker(self.env, "open", "10.0.0.21", "198.51.100.7", "443")
        self.assertTrue(committed["ok"], committed)
        run_worker(self.env, "advance", "10")

        # 进程 B 写到一半（BEGIN IMMEDIATE + INSERT）被 SIGKILL。
        writer = self.spawn("hold-write", "crash", "60")
        self.assertTrue(read_line(writer)["holding"])
        writer.send_signal(signal.SIGKILL)
        writer.wait(timeout=10)

        # 进程 C 看到：已提交的连接和时钟都在，未提交的行不存在，也没有残留
        # 的写锁（能继续写入）。
        after = run_worker(self.env, "state-after-crash", "crash")
        self.assertTrue(after["ok"], after)
        self.assertEqual(after["leaked_rows"], [])
        snapshot = after["snapshot"]
        self.assertEqual(snapshot["clock"]["now"], 10)
        self.assertEqual(snapshot["summary"]["active_connections"], 1)
        self.assertEqual(snapshot["connections"][0]["id"], committed["connection"]["id"])

        # 接着做：关闭继续、建连继续。
        closed = run_worker(self.env, "close", str(committed["connection"]["id"]))
        self.assertTrue(closed["ok"], closed)
        reopened = run_worker(self.env, "open", "10.0.0.31", "198.51.100.8", "443")
        self.assertTrue(reopened["ok"], reopened)
        final = self.snapshot()
        self.assertEqual(final["summary"]["active_connections"], 1)
        self.assertEqual(final["summary"]["cooldowns"], 1)

    def test_restart_reads_same_state_from_new_process(self):
        opened = run_worker(self.env, "open", "10.0.0.21", "198.51.100.7", "443")
        self.assertTrue(opened["ok"], opened)
        # 新进程（相当于一个刚重启的 worker）直接读到同一场演练。
        fresh = run_worker(self.env, "snapshot")
        self.assertEqual(fresh["snapshot"]["summary"]["active_connections"], 1)
        self.assertEqual(
            fresh["snapshot"]["connections"][0]["id"], opened["connection"]["id"]
        )
        self.assertEqual(
            fresh["snapshot"]["config"]["public_ip"], "203.0.113.10"
        )

    def test_persisted_cooldown_survives_restart_with_consistent_length(self):
        opened = run_worker(self.env, "open", "10.0.0.21", "198.51.100.7", "443")
        run_worker(self.env, "close", str(opened["connection"]["id"]))
        # 用不同环境变量重启：仍以库里的冷却时长为准，截止时间不漂移。
        env = make_env(self.db_path)
        env["NATLAB_COOLDOWN_SECONDS"] = "5"
        snapshot = json.loads(
            subprocess.run(
                [sys.executable, "-I", WORKER, "snapshot"],
                env=env,
                capture_output=True,
                text=True,
                cwd=ROOT,
                check=True,
            ).stdout
        )["snapshot"]
        self.assertEqual(snapshot["clock"]["cooldown_seconds"], 60)
        self.assertEqual(snapshot["cooldowns"][0]["cooldown_until"], 60)


class WalModeTests(SharedStateTestCase):
    def test_database_is_in_wal_mode(self):
        connection = sqlite3.connect(self.db_path)
        try:
            mode = connection.execute("PRAGMA journal_mode").fetchone()[0]
        finally:
            connection.close()
        self.assertEqual(mode.lower(), "wal")


if __name__ == "__main__":
    unittest.main()
