from app.models.task import TaskStatus

# Valid transitions: current_status -> set of allowed next statuses
VALID_TRANSITIONS: dict[TaskStatus, set[TaskStatus]] = {
    TaskStatus.PENDING:   {TaskStatus.READY, TaskStatus.CANCELLED},
    TaskStatus.READY:     {TaskStatus.RUNNING, TaskStatus.CANCELLED},
    TaskStatus.RUNNING:   {TaskStatus.SUCCEEDED, TaskStatus.RETRYING, TaskStatus.FAILED, TaskStatus.PENDING},
    TaskStatus.RETRYING:  {TaskStatus.READY, TaskStatus.FAILED},
    TaskStatus.SUCCEEDED: set(),  # terminal
    TaskStatus.FAILED:    set(),  # terminal
    TaskStatus.CANCELLED: set(),  # terminal
}

TERMINAL_STATUSES = {TaskStatus.SUCCEEDED, TaskStatus.FAILED, TaskStatus.CANCELLED}


def is_transition_valid(current: TaskStatus, next_status: TaskStatus) -> bool:
    return next_status in VALID_TRANSITIONS.get(current, set())


def is_terminal(status: TaskStatus) -> bool:
    return status in TERMINAL_STATUSES
