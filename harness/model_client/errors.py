from harness.errors import PermanentError, RetryLaterError


class ModelRequestRejectedError(PermanentError):
    pass


class ModelStoppedEarlyError(PermanentError):
    pass


class RateLimitedError(RetryLaterError):
    pass
