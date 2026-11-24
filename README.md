# TCP NAT 演练台（双 worker 共享 SQLite 状态）

值班员排查“采集终端连不上游”用的 TCP NAT 演练页。在网页上设一个公网出口
（IP + 端口范围），模拟内网端点向不同上游端点建连，观察分到的公网端口；
再推进演练时钟、从指定上游向公网端口打回包，看送达的内网端点或丢弃原因。

一场演练的状态（公网出口配置、映射、冷却记录、演练时钟）存放在一个本地
SQLite 文件里，两个 gunicorn worker 进程同时读写这一份状态：请求落在哪个
worker 上都看到同一张表。

## 快速启动

```bash
docker compose up --build
# 浏览器打开 http://localhost:8000
```

Compose 固定 `gunicorn --workers 2 --threads 8`，两个 worker 共用卷里的
`/data/natlab.sqlite3`。页面右上角时钟会显示当前响应来自哪个 worker 进程
（`X-Natlab-Worker`），反复刷新即可看到两个 PID 交替出现。

冷却时长默认 60 秒（演练时间），可用环境变量调整：

```bash
NATLAB_COOLDOWN_SECONDS=10 NATLAB_PORT=8080 docker compose up --build
```

> 冷却时长在状态库首次创建时写入数据库；之后再改环境变量，仍以库里的值为准
> （避免两个 worker 算出不同的冷却截止时间）。要换时长先
> `docker compose down -v`，或在页面里清空演练数据并重建库。

没有 Docker 时本地直跑（同样两个 worker）：

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
NATLAB_DB_PATH=./natlab.sqlite3 \
  gunicorn --bind 127.0.0.1:8000 --workers 2 --threads 8 wsgi:app
```

## 多进程一致性怎么保证

状态层在 `natlab/db.py`，状态机在 `natlab/core.py`：

| 要求 | 实现 |
| --- | --- |
| 两个 worker 共用映射 / 冷却 / 出口配置 / 演练时钟 | 单一 SQLite 文件（`NATLAB_DB_PATH`），`meta` 放配置与时钟，`connections` / `cooldowns` 放演练数据 |
| 同抢最后一个公网端口只能有一笔成功 | 建连的“扫描空闲端口 + 插入映射 + 递增序号”在同一个 `BEGIN IMMEDIATE` 写事务里；SQLite 只允许一个写者，后者提交前看不到前者的行，且 `UNIQUE(public_port, upstream_ip, upstream_port)` 兜底 |
| 关闭连接和登记冷却一起生效 | `DELETE connections` 与 `INSERT cooldowns` 在同一写事务提交，外部看不到中间态 |
| 写入未提交时查询无需等待、读到上次提交的完整状态 | WAL 模式下读事务用快照，不取写锁；查询路径不执行任何写 PRAGMA、也不在读取时清理数据，过期冷却按演练时钟在查询结果里过滤 |
| 进程中途退出：已提交继续、未提交不生效 | WAL + `synchronous=FULL`；进程退出时内核释放锁，未提交事务由 SQLite 回滚 |
| 两个 worker 看到的冷却时长一致 | 首次建库把 `cooldown_seconds` 写进 `meta`，之后启动以库里为准 |

写入竞争超过 `busy_timeout`（10 秒）时，API 返回 503 `STATE_BUSY`，而不是 500。

## 演练规则（页面实现口径）

| 规则 | 实现 |
| --- | --- |
| 不同上游端点可共用公网端口 | 映射键是 `(公网端口, 上游端点)` |
| 同一上游端点的连接绝不撞号 | 分配时排除该上游所有在用与冷却中的端口 |
| 关闭后 `(公网端口, 原上游)` 冷却 60 秒 | `cooldowns` 表按该键隔离，到期自动释放 |
| 其他上游不受冷却影响 | 冷却只锁原上游该端口 |
| 耗尽时列出该上游在用/冷却端口数 | 409 + `active_count` / `cooling_count` / 端口明细 |
| 冷却中的迟包丢弃 | 回包先查在用映射，再查未到期冷却，命中即 `COOLDOWN_LATE` |
| 可推进演练时钟 | 虚拟秒数（存库），不依赖真实时间，多个 worker 看到同一个时刻 |

## HTTP API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/api/state` | 当前快照（配置、时钟、连接、冷却、按上游汇总） |
| POST | `/api/config` | 设置 `public_ip` / `port_min` / `port_max`；`replace=true` 清空后应用 |
| POST | `/api/reset` | 清空连接与冷却，保留配置和时钟 |
| POST | `/api/clock/advance` | `{"seconds": N}` 推进演练时钟 |
| POST | `/api/connections` | `internal_ip/internal_port/upstream_ip/upstream_port` 建连 |
| POST | `/api/connections/<id>/close` | 关闭连接并进入冷却 |
| POST | `/api/replies` | `upstream_ip/upstream_port/public_port` 模拟回包 |
| GET | `/healthz` | 健康检查 |

变更类接口返回 `{"snapshot": ..., "result": ...}`；业务错误返回 4xx +
`{"error": {"code", "message", "details"}}`；状态库写锁超时返回 503
`STATE_BUSY`。所有响应带 `X-Natlab-Worker: <pid>`。

回包丢弃原因码：`COOLDOWN_LATE`、`UPSTREAM_MISMATCH`、`PORT_OUT_OF_RANGE`、
`NO_MAPPING`。

## 自测

```bash
# 1. 后端单元 + HTTP 测试（29 项）
PYTHONPATH=. python3 -m unittest discover -s tests -v

# 2. 跨进程测试（8 项）：真实子进程抢端口 / 写事务未提交时读取 / SIGKILL 恢复
PYTHONPATH=. python3 -m unittest tests.test_multiprocess -v

# 3. 前端交互桩（17 项断言）
node tests/frontend_smoke.mjs

# 4. 真实 gunicorn 双 worker 端到端（需要已装 requirements）
PYTHONPATH=. python3 tests/live_two_workers.py
```

`tests/frontend_smoke.mjs` 用最小 DOM 桩加载页面里的真实脚本，按后端返回形状
驱动交互，防止 JS 与 API 字段漂移；没有 Node 时可跳过。
`tests/worker_cli.py` 是跨进程测试用的进程入口，也可手工演练。

## 结构

```
natlab/db.py             SQLite 打开/事务/WAL/建表
natlab/core.py           状态机：分配、复用、冷却、回包、快照
natlab/__init__.py       Flask 应用工厂 + JSON API
natlab/templates/index.html  单页演练台
wsgi.py                  gunicorn 入口
tests/test_nat.py        单进程单元 + HTTP 测试
tests/test_multiprocess.py  跨进程一致性测试
tests/worker_cli.py      跨进程测试的独立进程入口
tests/live_two_workers.py   真实 gunicorn 双 worker 端到端
tests/frontend_smoke.mjs 前端桩冒烟
Dockerfile / docker-compose.yml
```

## 已知边界

- 只支持“同一台机器上的多个进程”共用 SQLite 文件；跨主机部署需要换成
  真正的数据库（SQLite 的文件锁不跨网络文件系统）。
- 建连按端口从小到大线性扫描，端口范围极大且长期满载时扫描开销随范围增长。
- 状态库里没有鉴权/多租户概念，只有一场演练；公网 IP 的语义由页面口径决定。
