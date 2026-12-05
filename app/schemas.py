"""Pydantic 请求/响应模型。"""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field, model_validator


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


# ---------------------------------------------------------------------------
# 取证保全清单（重启前留证）
# ---------------------------------------------------------------------------


class TargetGroup(BaseModel):
    exception_type: str = Field(..., min_length=1, description="异常类型，如 ValueError")
    last_file: str = Field(..., min_length=1, description="末帧文件路径")
    last_line: int = Field(..., ge=1, description="末帧行号")


class RetentionSelectRequest(BaseModel):
    candidate_run_ids: list[str] = Field(
        ...,
        min_length=1,
        max_length=16,
        description="待重启的启动编号（容器副本），最多 16 个、不可重复",
    )
    target_groups: list[TargetGroup] = Field(
        ..., min_length=1, description="要保全的组：异常类型 + 末帧位置"
    )

    @model_validator(mode="after")
    def _validate_unique(self):
        blank = [r for r in self.candidate_run_ids if not r.strip()]
        if blank:
            raise ValueError("candidate_run_ids 不能含空字符串")
        if len(set(self.candidate_run_ids)) != len(self.candidate_run_ids):
            raise ValueError("candidate_run_ids 存在重复的启动编号")
        keys = [(g.exception_type, g.last_file, g.last_line)
                for g in self.target_groups]
        if len(set(keys)) != len(keys):
            raise ValueError("target_groups 存在重复的组（异常类型+末帧位置相同）")
        return self


class RetentionConfirmRequest(BaseModel):
    retain_run_ids: list[str] = Field(
        ..., min_length=1, description="凭清单编号确认时回传的保全副本编号"
    )

    @model_validator(mode="after")
    def _validate_unique(self):
        if any(not r.strip() for r in self.retain_run_ids):
            raise ValueError("retain_run_ids 不能含空字符串")
        if len(set(self.retain_run_ids)) != len(self.retain_run_ids):
            raise ValueError("retain_run_ids 存在重复的启动编号")
        return self


class InvestigableStackOut(BaseModel):
    run_id: str
    start_line: int
    terminal_line: int
    exception_type: str
    exception_message: str
    last_file: str
    last_line: int
    frames: list[dict[str, Any]]


class TargetGroupCoverageOut(BaseModel):
    exception_type: str
    last_file: str
    last_line: int
    covered: bool
    covered_by: list[str] = Field(
        default_factory=list, description="候选中能覆盖该组的全部启动编号"
    )
    investigable_stacks: list[InvestigableStackOut] = Field(
        default_factory=list,
        description="选中副本内该组当前可查的完整堆栈",
    )


class RetentionSelectResponse(BaseModel):
    retention_id: str | None = Field(
        None, description="清单编号；覆盖不全、未出清单时为 null"
    )
    status: str = Field(
        ..., description="ready=已出清单；incomplete=覆盖不全、暂不出清单"
    )
    snapshot_seq: int
    candidate_run_ids: list[str]
    target_groups: list[TargetGroupCoverageOut]
    missing_groups: list[TargetGroup] = Field(default_factory=list)
    retain_run_ids: list[str] = Field(default_factory=list)
    minimum_size: int | None = None
    unknown_candidate_run_ids: list[str] = Field(
        default_factory=list, description="尚未入账（不存在）的候选启动编号"
    )


class RestartableRunOut(BaseModel):
    run_id: str
    has_complete_stack: bool


class RetentionConfirmResponse(BaseModel):
    retention_id: str
    status: str = Field(..., description="confirmed=已确认；reselect_required=需重选")
    snapshot_seq: int
    coverage_changed: bool = Field(
        ..., description="相对出清单时点，候选的覆盖关系是否已变化"
    )
    retain_run_ids: list[str]
    restartable_run_ids: list[str] = Field(default_factory=list)
    restartable: list[RestartableRunOut] = Field(default_factory=list)
    target_groups: list[TargetGroupCoverageOut] = Field(default_factory=list)
    missing_groups: list[TargetGroup] = Field(default_factory=list)
    current_minimum_size: int | None = None
    reason: str | None = None


class RetentionListSummary(BaseModel):
    retention_id: str
    status: str
    created_snapshot_seq: int
    confirmed_snapshot_seq: int | None
    candidate_run_ids: list[str]
    retain_run_ids: list[str]
    target_count: int
    created_at: str
    confirmed_at: str | None
