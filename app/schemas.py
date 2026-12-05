"""Pydantic 请求/响应模型。"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field


class LogLine(BaseModel):
    run_id: str = Field(..., min_length=1, description="启动编号（容器副本启动序号）")
    line_no: int = Field(..., ge=1, description="stderr 中的行号，从 1 开始")
    content: str = Field(..., description="该行原文，不含行尾换行")


class BatchIngestRequest(BaseModel):
    batch_id: str = Field(..., min_length=1, description="本次提交批次编号")
    lines: list[LogLine] = Field(..., min_length=1)


class CorrectionRequest(BaseModel):
    content: str = Field(..., description="该行更正后的原文")


class HealthResponse(BaseModel):
    status: str
    db: str


class SnapshotMeta(BaseModel):
    snapshot_seq: int
    snapshot_at: str
    recalculated_runs: list[str]
    total_groups: int
    total_stacks: int
    total_pending: int


class StackOut(BaseModel):
    run_id: str
    start_line: int
    terminal_line: int
    exception_type: str
    exception_message: str
    last_file: str
    last_line: int
    frames: list[dict[str, Any]]


class GroupOut(BaseModel):
    group_id: int
    exception_type: str
    last_file: str
    last_line: int
    stack_count: int
    stacks: list[StackOut]


class PendingOut(BaseModel):
    run_id: str
    start_line: int
    through_line: int
    missing_lines: list[int]
    awaiting_terminal: bool
    reason: str
    frames: list[dict[str, Any]]


class SnapshotResponse(BaseModel):
    snapshot: SnapshotMeta
    groups: list[GroupOut]
    pending: list[PendingOut]
