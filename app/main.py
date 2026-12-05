"""FastAPI 入口。

端点
----
POST /logs/batches        分批接收 stderr 行（允许乱序、跨批补交）
PUT  /runs/{run_id}/lines/{line_no}  按启动编号+行号更正原文
GET  /snapshot            同事务快照：分组计数、组内堆栈、待补项 + 本次重算的启动编号
GET  /runs/{run_id}/lines 查看某启动编号当前原文
GET  /health              健康检查
GET  /docs                Swagger UI 演示页
"""

from __future__ import annotations

import os
from contextlib import asynccontextmanager

from fastapi import Depends, FastAPI, HTTPException
from fastapi.responses import RedirectResponse

from . import database
from .schemas import (
    BatchIngestRequest,
    CorrectionRequest,
    HealthResponse,
    SnapshotResponse,
)


def _db_path() -> str:
    # 每次请求读取，便于测试通过环境变量切换临时库
    return os.environ.get("GROUPER_DB", "/data/grouper.db")


@asynccontextmanager
async def lifespan(app: FastAPI):
    conn = database.connect(_db_path())
    try:
        database.init_db(conn)
    finally:
        conn.close()
    yield


app = FastAPI(
    title="异常归组 API",
    description=(
        "接收容器副本乱序补交的普通 Python 堆栈 stderr，"
        "按异常类型与最后一帧文件/行号归组；缺行列入待补；"
        "支持按 (启动编号, 行号) 更正原文并增量重算。"
    ),
    version="1.0.0",
    lifespan=lifespan,
)


def get_conn():
    conn = database.connect(_db_path())
    try:
        yield conn
    finally:
        conn.close()


@app.get("/", include_in_schema=False)
def root():
    return RedirectResponse(url="/docs")


@app.get("/health", response_model=HealthResponse, tags=["meta"])
def health():
    return {"status": "ok", "db": _db_path()}


@app.post("/logs/batches", tags=["ingest"])
def ingest_batch(request: BatchIngestRequest, conn=Depends(get_conn)):
    result = database.ingest_batch(
        conn,
        request.batch_id,
        [item.model_dump() for item in request.lines],
    )
    return result


@app.put("/runs/{run_id}/lines/{line_no}", tags=["ingest"])
def correct_line(run_id: str, line_no: int, request: CorrectionRequest,
                 conn=Depends(get_conn)):
    if line_no < 1:
        raise HTTPException(status_code=422, detail="line_no 必须 >= 1")
    result = database.correct_line(conn, run_id, line_no, request.content)
    if result is None:
        raise HTTPException(
            status_code=404,
            detail=f"启动 {run_id} 的第 {line_no} 行不存在，无法更正（请先摄入）",
        )
    return result


@app.get("/snapshot", response_model=SnapshotResponse, tags=["query"])
def snapshot(run_id: str | None = None, conn=Depends(get_conn)):
    return database.get_snapshot(conn, run_id)


@app.get("/runs/{run_id}/lines", tags=["query"])
def get_run_lines(run_id: str, conn=Depends(get_conn)):
    if not database.run_exists(conn, run_id):
        raise HTTPException(status_code=404, detail=f"启动 {run_id} 不存在")
    return {"run_id": run_id, "lines": database.list_lines(conn, run_id)}
