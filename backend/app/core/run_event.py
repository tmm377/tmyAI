"""RunEvent 的 Python 表达；JSON 字段与 shared/run-event.ts 保持一致。"""

from datetime import datetime, timezone
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter, field_validator


def now_iso() -> str:
    """与 JS Date.toISOString() 一样输出 UTC、毫秒精度的 ISO 8601 时间。"""
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class ProtocolModel(BaseModel):
    """所有协议对象的校验基类：拒绝多余字段，不自动把字符串转成整数等类型。"""

    # populate_by_name 允许用 Python 字段名或 JSON 别名构造对象。
    model_config = ConfigDict(extra="forbid", strict=True, populate_by_name=True)


class RunEventBase(ProtocolModel):
    """业务事件的公共字段；这里只校验单个事件，不检查跨事件的先后顺序。"""

    run_id: str = Field(alias="runId", min_length=1)  # 同一次执行的唯一标识。
    seq: int = Field(ge=1)  # 从 1 开始；是否连续递增由业务层保证。
    timestamp: str  # 事件生成时间，不是客户端收到事件的时间。

    @field_validator("timestamp")
    @classmethod
    def validate_timestamp(cls, value: str) -> str:
        """构造/校验对象时自动执行；拒绝无时区的时间，避免各机器解释不一致。"""
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            raise ValueError("timestamp 必须是带时区的 ISO 8601 时间")
        return value


# 下列 Data 类描述事件的 data 部分，后面的事件类再补上 type 和公共字段。
class EmptyData(ProtocolModel):
    """开始/成功事件的空载荷，序列化为 {}。"""

    pass


class TextDeltaData(ProtocolModel):
    delta: str  # 本次新增文字，不包含之前已发送的片段。


class RunFailedData(ProtocolModel):
    code: str  # 供程序判断的错误码。
    message: str  # 供人阅读的错误说明。


# Literal 固定 type 的取值，让前端和校验器能据此区分四类事件。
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


# RunEvent 表示“四选一”；discriminator 根据 type 选择正确的事件模型。
RunEvent = Annotated[
    RunStarted | TextDelta | RunCompleted | RunFailed,
    Field(discriminator="type"),
]
# 用于把外部字典/JSON 校验成上述联合类型，主要供协议测试或输入校验使用。
run_event_adapter = TypeAdapter(RunEvent)
