from datetime import timedelta


class PermanentError(Exception):
    pass


class RetryLaterError(Exception):
    delay: timedelta

    def __init__(self, message: str, delay: timedelta) -> None:
        super().__init__(message)
        self.delay = delay
