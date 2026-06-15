from collections import defaultdict, deque
from app.schemas.job import TaskDefinition


class DAGValidationError(Exception):
    pass


def validate_and_sort(tasks: list[TaskDefinition]) -> list[str]:
    """
    Validate the DAG and return task names in topological order.
    Raises DAGValidationError if:
      - A dependency references a non-existent task name
      - A cycle is detected (Kahn's algorithm)
    """
    task_names = {t.name for t in tasks}

    for task in tasks:
        for dep in task.dependencies:
            if dep not in task_names:
                raise DAGValidationError(
                    f"Task '{task.name}' depends on unknown task '{dep}'"
                )

    # Build adjacency list and in-degree map
    in_degree: dict[str, int] = {t.name: 0 for t in tasks}
    adj: dict[str, list[str]] = defaultdict(list)

    for task in tasks:
        for dep in task.dependencies:
            adj[dep].append(task.name)
            in_degree[task.name] += 1

    # Kahn's algorithm
    queue = deque([name for name, deg in in_degree.items() if deg == 0])
    topo_order: list[str] = []

    while queue:
        node = queue.popleft()
        topo_order.append(node)
        for neighbor in adj[node]:
            in_degree[neighbor] -= 1
            if in_degree[neighbor] == 0:
                queue.append(neighbor)

    if len(topo_order) != len(tasks):
        raise DAGValidationError(
            "Cycle detected in task DAG — jobs must be acyclic"
        )

    return topo_order


def get_ready_tasks(
    tasks: list[dict],
    completed_task_ids: set[str],
) -> list[str]:
    """
    Given a list of task dicts (with 'id', 'status', 'dependencies' as task IDs)
    and the set of already-completed task IDs, return IDs of tasks that are
    now PENDING and have all dependencies satisfied.
    """
    ready = []
    for task in tasks:
        if task["status"] != "PENDING":
            continue
        if all(dep_id in completed_task_ids for dep_id in task["dependencies"]):
            ready.append(task["id"])
    return ready
