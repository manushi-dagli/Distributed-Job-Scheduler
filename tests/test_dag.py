import pytest
from app.schemas.job import TaskDefinition
from app.services.dag import validate_and_sort, get_ready_tasks, DAGValidationError


def make_task(name: str, deps: list[str] = None) -> TaskDefinition:
    return TaskDefinition(name=name, command=f"cmd_{name}", dependencies=deps or [])


class TestValidateAndSort:
    def test_linear_chain(self):
        tasks = [make_task("a"), make_task("b", ["a"]), make_task("c", ["b"])]
        order = validate_and_sort(tasks)
        assert order.index("a") < order.index("b") < order.index("c")

    def test_parallel_tasks(self):
        tasks = [make_task("a"), make_task("b"), make_task("c", ["a", "b"])]
        order = validate_and_sort(tasks)
        assert order.index("a") < order.index("c")
        assert order.index("b") < order.index("c")

    def test_single_task_no_deps(self):
        tasks = [make_task("solo")]
        order = validate_and_sort(tasks)
        assert order == ["solo"]

    def test_cycle_raises(self):
        tasks = [make_task("a", ["b"]), make_task("b", ["a"])]
        with pytest.raises(DAGValidationError, match="Cycle"):
            validate_and_sort(tasks)

    def test_self_cycle_raises(self):
        tasks = [make_task("a", ["a"])]
        with pytest.raises(DAGValidationError):
            validate_and_sort(tasks)

    def test_unknown_dependency_raises(self):
        tasks = [make_task("a", ["nonexistent"])]
        with pytest.raises(DAGValidationError, match="unknown task"):
            validate_and_sort(tasks)

    def test_diamond_dag(self):
        tasks = [
            make_task("start"),
            make_task("left", ["start"]),
            make_task("right", ["start"]),
            make_task("end", ["left", "right"]),
        ]
        order = validate_and_sort(tasks)
        assert order.index("start") < order.index("left")
        assert order.index("start") < order.index("right")
        assert order.index("left") < order.index("end")
        assert order.index("right") < order.index("end")


class TestGetReadyTasks:
    def _task(self, id, status, deps):
        return {"id": id, "status": status, "dependencies": deps}

    def test_no_deps_task_is_ready(self):
        tasks = [self._task("t1", "PENDING", [])]
        ready = get_ready_tasks(tasks, set())
        assert ready == ["t1"]

    def test_task_with_unsatisfied_dep_not_ready(self):
        tasks = [
            self._task("t1", "PENDING", []),
            self._task("t2", "PENDING", ["t1"]),
        ]
        ready = get_ready_tasks(tasks, set())
        assert "t2" not in ready

    def test_task_becomes_ready_after_dep_completes(self):
        tasks = [self._task("t2", "PENDING", ["t1"])]
        ready = get_ready_tasks(tasks, {"t1"})
        assert ready == ["t2"]

    def test_non_pending_tasks_skipped(self):
        tasks = [self._task("t1", "RUNNING", [])]
        ready = get_ready_tasks(tasks, set())
        assert ready == []
