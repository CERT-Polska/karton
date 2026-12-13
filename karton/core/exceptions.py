class InvalidIdentityError(Exception):
    pass


class TaskTimeoutError(BaseException):
    pass


class HardShutdownInterrupt(BaseException):
    pass


class BindExpiredError(Exception):
    pass


class TaskEgressFilterError(Exception):
    pass


class HeartbeatExpiredError(Exception):
    pass


class TaskRestartError(Exception):
    """
    The task can no longer be restarted: it's gone from the registry or left
    the CRASHED state (task trees are sealed once finished - a task may only
    be restarted while its crashed debris still exists).
    """

