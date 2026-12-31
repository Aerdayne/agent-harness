from typing import Protocol

from pydantic import BaseModel

from harness.model_client.types import Usage


class UsageRecord(BaseModel):
    tenant_id: str
    model: str
    workflow_id: str | None
    activity_id: str | None
    attempt: int | None
    usage: Usage


class UsageRecorder(Protocol):
    async def record(self, usage_record: UsageRecord) -> None: ...
