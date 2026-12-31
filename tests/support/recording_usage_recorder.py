from harness.model_client.usage_recorder import UsageRecord


class RecordingUsageRecorder:
    usage_records: list[UsageRecord]

    def __init__(self) -> None:
        self.usage_records = []

    async def record(self, usage_record: UsageRecord) -> None:
        self.usage_records.append(usage_record)
