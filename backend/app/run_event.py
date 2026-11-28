"""RunEvent 的 Python 表达；JSON 字段与 shared/run-event.ts 保持一致。"""

from datetime import datetime, timezone
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, field_validator


def now_iso() -> str:
    """与 JS Date.toISOString() 一样输出 UTC、毫秒精度的 ISO 8601 时间。"""
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class ProtocolModel(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, populate_by_name=True)


class RunEventBase(ProtocolModel):
    run_id: str = Field(alias="runId", min_length=1)
    seq: int = Field(ge=1)
    timestamp: str

    @field_validator("timestamp")
    @classmethod
    def validate_timestamp(cls, value: str) -> str:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            raise ValueError("timestamp 必须是带时区的 ISO 8601 时间")
        return value


class EmptyData(ProtocolModel):
    pass


class TextDeltaData(ProtocolModel):
    delta: str


class RunFailedData(ProtocolModel):
    code: str
    message: str


class RunStarted(RunEventBase):
    type: Literal["run.started"] = "run.started"
    data: EmptyData


class TextDelta(RunEventBase):
    type: Literal["text.delta"] = "text.delta"
    data: TextDeltaData


class RunCompleted(RunEventBase):
    type: Literal["run.completed"] = "run.completed"
    data: EmptyData


class RunFailed(RunEventBase):
    type: Literal["run.failed"] = "run.failed"
    data: RunFailedData


RunEvent = Annotated[
    RunStarted | TextDelta | RunCompleted | RunFailed,
    Field(discriminator="type"),
]
run_event_adapter = TypeAdapter(RunEvent)
