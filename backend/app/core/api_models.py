"""HTTP 请求/响应模型；字段别名统一为 camelCase，和 RunEvent 风格一致。

输入拒绝额外字段，因此请求体中的 admin、ownerId 等不能改变真实身份。
模型只做形状与长度校验，权限和生命周期仍由 RunControl/RunStore 校验。
"""

from typing import Literal

from pydantic import Field, field_validator

from .run_event import ProtocolModel, RunEvent
from .run_store import RunSnapshot, RunStatus


class CreateRunRequest(ProtocolModel):
    prompt: str = Field(min_length=1, max_length=32000)

    @field_validator("prompt")
    @classmethod
    def nonblank_prompt(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("prompt 不能全为空白")
        return value


class CancelRequest(ProtocolModel):
    reason: str = Field(default="用户主动取消", min_length=1, max_length=200)

    @field_validator("reason")
    @classmethod
    def nonblank_reason(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("reason 不能全为空白")
        return value


class BatchCancelRequest(CancelRequest):
    # 有界批量，避免单个请求提交无上限的 ID 列表占用服务。
    run_ids: list[str] = Field(alias="runIds", min_length=1, max_length=100)

    @field_validator("run_ids")
    @classmethod
    def nonempty_ids(cls, value: list[str]) -> list[str]:
        if any(not item.strip() or len(item) > 128 for item in value):
            raise ValueError("runIds 中的 ID 不能为空且长度不能超过 128")
        return value


class RunView(ProtocolModel):
    run_id: str = Field(alias="runId")
    owner_id: str = Field(alias="ownerId")
    status: RunStatus
    created_at: str = Field(alias="createdAt")
    updated_at: str = Field(alias="updatedAt")
    last_seq: int = Field(alias="lastSeq")

    @classmethod
    def from_snapshot(cls, run: RunSnapshot) -> "RunView":
        return cls(
            run_id=run.run_id, owner_id=run.owner_id, status=run.status,
            created_at=run.created_at, updated_at=run.updated_at, last_seq=run.last_seq,
        )


class ActiveRunsView(ProtocolModel):
    runs: list[RunView]


class CancelView(ProtocolModel):
    run_id: str = Field(alias="runId")
    status: RunStatus
    outcome: Literal["cancel_requested", "already_finished"]


class BatchCancelItem(ProtocolModel):
    run_id: str = Field(alias="runId")
    status: RunStatus | None = None
    outcome: Literal["cancel_requested", "already_finished", "not_found"]
    http_status: int = Field(alias="httpStatus")


class BatchCancelView(ProtocolModel):
    results: list[BatchCancelItem]


class HistoryView(ProtocolModel):
    run_id: str = Field(alias="runId")
    events: list[RunEvent]
