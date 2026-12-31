from harness.model_client.usage_recorder import UsageRecord


class InMemoryUsageRecorder:
    _usage_records: list[UsageRecord]

    def __init__(self) -> None:
        self._usage_records = []

    async def record(self, usage_record: UsageRecord) -> None:
        self._usage_records.append(usage_record)
