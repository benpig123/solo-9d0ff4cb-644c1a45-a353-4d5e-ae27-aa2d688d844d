"""WSGI 入口，供 gunicorn 使用。

每个 gunicorn worker 导入本模块时各自创建一个 Flask 应用，但都通过
NATLAB_DB_PATH 指向同一个 SQLite 文件，因此两个 worker 看到的始终是同一场
演练（见 natlab/db.py 与 natlab/core.py 的跨进程事务说明）。
"""

from natlab import create_app

app = create_app()

__all__ = ["app"]
