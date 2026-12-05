"""pytest 夹具：每个用例使用独立临时 SQLite，并通过 TestClient 打 API。"""

import os
import tempfile

import pytest
from fastapi.testclient import TestClient


@pytest.fixture()
def client(monkeypatch):
    tmp_dir = tempfile.mkdtemp(prefix="grouper-test-")
    db_path = os.path.join(tmp_dir, "test.db")
    monkeypatch.setenv("GROUPER_DB", db_path)

    # 延迟导入，确保 app.main.DB_PATH 读取到环境变量
    from app.main import app

    with TestClient(app) as c:
        yield c


def traceback_lines(start: int, exc: str, message: str, file_: str, line: int,
                    func: str = "boom") -> dict[int, str]:
    """构造一条 4 行普通堆栈：头 / 帧 / 上下文 / 异常末行。"""
    return {
        start: "Traceback (most recent call last):",
        start + 1: f'  File "{file_}", line {line}, in {func}',
        start + 2: "    raise " + exc,
        start + 3: f"{exc}: {message}",
    }
