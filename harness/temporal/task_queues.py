from enum import StrEnum


class TaskQueue(StrEnum):
    WITHIN_5_SECONDS = "within-5-seconds"
    WITHIN_1_MINUTE = "within-1-minute"
    WITHIN_15_MINUTES = "within-15-minutes"
