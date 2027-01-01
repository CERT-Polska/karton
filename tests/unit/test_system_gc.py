import unittest
from unittest.mock import MagicMock, call, patch

from karton.core.backend import KartonBind, KartonMetrics
from karton.core.backend.direct import KARTON_TASKS_QUEUE, KartonBackend
from karton.core.config import Config
from karton.core.task import Task, TaskState
from karton.system.system import SystemService


def _make_system_service(task_dispatched_timeout: int = 100) -> SystemService:
    config = Config(check_sections=False)
    config.load_from_dict(
        {
            "redis": {"host": "localhost"},
            "system": {
                "task_dispatched_timeout": task_dispatched_timeout,
            },
        }
    )

    def fake_base_init(self: SystemService, config: Config | None) -> None:
        assert config is not None
        self.config = config
        self.backend = MagicMock(spec=KartonBackend)

    with patch("karton.core.base.KartonServiceBase.__init__", fake_base_init):
        service = SystemService(config=config)

    service.backend.get_task_ids_from_queue.return_value = []
    service.backend.get_online_identities.return_value = {"worker"}
    service.backend.get_binds.return_value = []
    service.backend.get_queue_names.side_effect = lambda identity: [
        identity,
        f"karton.queue.high:{identity}",
        f"karton.queue.normal:{identity}",
        f"karton.queue.low:{identity}",
    ]
    return service


def _make_spawned_task(
    receiver: str | None = "worker",
    last_update: float | None = 0.0,
) -> Task:
    headers = {"type": "test", "kind": "sample"}
    if receiver is not None:
        headers["receiver"] = receiver
    return Task(
        headers=headers,
        _status=TaskState.SPAWNED,
        _last_update=last_update,
    )


class TestSystemGCSpawnedTasks(unittest.TestCase):
    def test_spawned_task_missing_from_queue_collected_after_timeout(self) -> None:
        service = _make_system_service(task_dispatched_timeout=100)
        task = _make_spawned_task(receiver="worker", last_update=1.0)
        service.backend.iter_all_tasks.return_value = [task]
        service.backend.get_task_ids_from_queue.return_value = []

        # First GC observes task missing from queue; must not delete yet
        # even though task.last_update is far older than timeout.
        with patch("karton.system.system.time.monotonic", return_value=1000.0):
            service.gc_collect_tasks()
        service.backend.delete_tasks.assert_not_called()
        self.assertEqual(service._spawned_missing_since[task.uid], 1000.0)

        # At exact timeout boundary (strict >), still keep the task.
        with patch("karton.system.system.time.monotonic", return_value=1100.0):
            service.gc_collect_tasks()
        service.backend.delete_tasks.assert_not_called()

        # After timeout elapses since first missing observation, delete it.
        with patch("karton.system.system.time.monotonic", return_value=1101.0):
            service.gc_collect_tasks()
        service.backend.delete_tasks.assert_called_once_with([task])
        service.backend.increment_metrics_list.assert_called_once_with(
            KartonMetrics.TASK_GARBAGE_COLLECTED, ["worker"]
        )
        self.assertNotIn(task.uid, service._spawned_missing_since)

    def test_spawned_task_in_queue_is_not_deleted(self) -> None:
        service = _make_system_service(task_dispatched_timeout=100)
        task = _make_spawned_task(receiver="worker", last_update=1.0)
        service.backend.iter_all_tasks.return_value = [task]

        def queue_ids(queue: str) -> list[str]:
            if queue == "karton.queue.normal:worker":
                return [task.uid]
            return []

        service.backend.get_task_ids_from_queue.side_effect = queue_ids

        with patch("karton.system.system.time.monotonic", return_value=1000.0):
            service.gc_collect_tasks()
        with patch("karton.system.system.time.monotonic", return_value=1200.0):
            service.gc_collect_tasks()
        service.backend.delete_tasks.assert_not_called()
        self.assertEqual(service._spawned_missing_since, {})

    def test_spawned_task_transitions_to_started_clears_tracking(self) -> None:
        service = _make_system_service(task_dispatched_timeout=100)
        task = _make_spawned_task(receiver="worker", last_update=1000.0)
        service.backend.iter_all_tasks.return_value = [task]

        with (
            patch("karton.system.system.time.time", return_value=1000.0),
            patch("karton.system.system.time.monotonic", return_value=1000.0),
        ):
            service.gc_collect_tasks()
        self.assertIn(task.uid, service._spawned_missing_since)

        task.status = TaskState.STARTED
        with (
            patch("karton.system.system.time.time", return_value=1050.0),
            patch("karton.system.system.time.monotonic", return_value=1050.0),
        ):
            service.gc_collect_tasks()
        self.assertNotIn(task.uid, service._spawned_missing_since)
        service.backend.delete_tasks.assert_not_called()

    def test_spawned_task_reappearing_in_queue_clears_tracking(self) -> None:
        service = _make_system_service(task_dispatched_timeout=100)
        task = _make_spawned_task(receiver="worker", last_update=1.0)
        service.backend.iter_all_tasks.return_value = [task]
        service.backend.get_task_ids_from_queue.return_value = []

        with patch("karton.system.system.time.monotonic", return_value=1000.0):
            service.gc_collect_tasks()
        self.assertIn(task.uid, service._spawned_missing_since)

        service.backend.get_task_ids_from_queue.side_effect = lambda q: (
            [task.uid] if q == "karton.queue.high:worker" else []
        )
        with patch("karton.system.system.time.monotonic", return_value=1050.0):
            service.gc_collect_tasks()
        self.assertNotIn(task.uid, service._spawned_missing_since)
        service.backend.delete_tasks.assert_not_called()

    def test_spawned_task_missing_with_no_receiver_collected_after_timeout(
        self,
    ) -> None:
        service = _make_system_service(task_dispatched_timeout=100)
        task = _make_spawned_task(receiver=None, last_update=None)
        service.backend.iter_all_tasks.return_value = [task]

        with patch("karton.system.system.time.monotonic", return_value=1000.0):
            service.gc_collect_tasks()
        service.backend.get_queue_names.assert_not_called()
        service.backend.delete_tasks.assert_not_called()
        self.assertEqual(service._spawned_missing_since[task.uid], 1000.0)

        with patch("karton.system.system.time.monotonic", return_value=1101.0):
            service.gc_collect_tasks()
        service.backend.delete_tasks.assert_called_once_with([task])
        service.backend.increment_metrics_list.assert_called_once_with(
            KartonMetrics.TASK_GARBAGE_COLLECTED, ["unknown"]
        )
        self.assertNotIn(task.uid, service._spawned_missing_since)

    def test_spawned_queue_lookup_cached_per_receiver_per_cycle(self) -> None:
        service = _make_system_service(task_dispatched_timeout=100)
        tasks = [
            _make_spawned_task(receiver="worker", last_update=1.0),
            _make_spawned_task(receiver="worker", last_update=2.0),
        ]
        service.backend.iter_all_tasks.return_value = tasks

        with patch("karton.system.system.time.monotonic", return_value=1000.0):
            service.gc_collect_tasks()

        expected_queue_calls = [
            call(KARTON_TASKS_QUEUE),
            call("worker"),
            call("karton.queue.high:worker"),
            call("karton.queue.normal:worker"),
            call("karton.queue.low:worker"),
        ]
        service.backend.get_queue_names.assert_called_once_with("worker")
        self.assertEqual(
            service.backend.get_task_ids_from_queue.call_args_list,
            expected_queue_calls,
        )

        # Next GC cycle re-queries queues rather than reusing stale data.
        with patch("karton.system.system.time.monotonic", return_value=1050.0):
            service.gc_collect_tasks()
        self.assertEqual(service.backend.get_queue_names.call_count, 2)
        self.assertEqual(
            service.backend.get_task_ids_from_queue.call_args_list,
            expected_queue_calls * 2,
        )

    def test_delete_tasks_failure_retains_tracking_for_retry(self) -> None:
        service = _make_system_service(task_dispatched_timeout=100)
        task = _make_spawned_task(receiver="worker", last_update=1.0)
        service.backend.iter_all_tasks.return_value = [task]

        with patch("karton.system.system.time.monotonic", return_value=1000.0):
            service.gc_collect_tasks()

        service.backend.delete_tasks.side_effect = RuntimeError("redis down")
        with (
            patch("karton.system.system.time.monotonic", return_value=1101.0),
            self.assertRaises(RuntimeError),
        ):
            service.gc_collect_tasks()
        self.assertEqual(service._spawned_missing_since[task.uid], 1000.0)
        service.backend.increment_metrics_list.assert_not_called()

        service.backend.delete_tasks.side_effect = None
        service.backend.delete_tasks.reset_mock()
        with patch("karton.system.system.time.monotonic", return_value=1102.0):
            service.gc_collect_tasks()
        service.backend.delete_tasks.assert_called_once_with([task])
        service.backend.increment_metrics_list.assert_called_once_with(
            KartonMetrics.TASK_GARBAGE_COLLECTED, ["worker"]
        )
        self.assertNotIn(task.uid, service._spawned_missing_since)

    def test_coexisting_spawned_tasks_preserve_remaining_timestamp(self) -> None:
        service = _make_system_service(task_dispatched_timeout=100)
        old_task = _make_spawned_task(receiver="worker", last_update=1.0)
        new_task = _make_spawned_task(receiver="worker", last_update=2.0)

        service.backend.iter_all_tasks.return_value = [old_task]
        with patch("karton.system.system.time.monotonic", return_value=1000.0):
            service.gc_collect_tasks()

        service.backend.iter_all_tasks.return_value = [old_task, new_task]
        with patch("karton.system.system.time.monotonic", return_value=1050.0):
            service.gc_collect_tasks()
        self.assertEqual(service._spawned_missing_since[old_task.uid], 1000.0)
        self.assertEqual(service._spawned_missing_since[new_task.uid], 1050.0)

        with patch("karton.system.system.time.monotonic", return_value=1101.0):
            service.gc_collect_tasks()
        service.backend.delete_tasks.assert_called_once_with([old_task])
        self.assertNotIn(old_task.uid, service._spawned_missing_since)
        self.assertEqual(service._spawned_missing_since[new_task.uid], 1050.0)

    def test_offline_non_persistent_receiver_evicts_tracking(self) -> None:
        service = _make_system_service(task_dispatched_timeout=100)
        task = _make_spawned_task(receiver="ephemeral", last_update=1.0)
        service.backend.iter_all_tasks.return_value = [task]
        service.backend.get_online_identities.return_value = {"ephemeral"}

        with patch("karton.system.system.time.monotonic", return_value=1000.0):
            service.gc_collect_tasks()
        self.assertIn(task.uid, service._spawned_missing_since)

        service.backend.get_online_identities.return_value = set()
        service.backend.get_binds.return_value = [
            KartonBind(
                identity="ephemeral",
                info="ephemeral",
                filters=[],
                version="1.0.0",
                service_version="1.0.0",
                persistent=False,
                is_async=False,
            )
        ]
        with patch("karton.system.system.time.monotonic", return_value=1010.0):
            service.gc_collect_tasks()
        service.backend.delete_tasks.assert_called_once_with([task])
        self.assertNotIn(task.uid, service._spawned_missing_since)

    def test_spawned_queue_lookup_isolated_per_receiver(self) -> None:
        service = _make_system_service(task_dispatched_timeout=100)
        service.backend.get_online_identities.return_value = {"worker_a", "worker_b"}
        task_a = _make_spawned_task(receiver="worker_a", last_update=1.0)
        task_b = _make_spawned_task(receiver="worker_b", last_update=1.0)
        service.backend.iter_all_tasks.return_value = [task_a, task_b]

        service.backend.get_task_ids_from_queue.side_effect = lambda q: (
            [task_a.uid, task_b.uid] if q == "karton.queue.normal:worker_a" else []
        )
        with patch("karton.system.system.time.monotonic", return_value=1000.0):
            service.gc_collect_tasks()
        self.assertNotIn(task_a.uid, service._spawned_missing_since)
        self.assertEqual(service._spawned_missing_since[task_b.uid], 1000.0)
        self.assertEqual(
            service.backend.get_queue_names.call_args_list,
            [call("worker_a"), call("worker_b")],
        )

    def test_spawned_task_disappearing_from_iter_all_tasks_evicts_tracking(
        self,
    ) -> None:
        service = _make_system_service(task_dispatched_timeout=100)
        task = _make_spawned_task(receiver="worker", last_update=1.0)
        service.backend.iter_all_tasks.return_value = [task]

        with patch("karton.system.system.time.monotonic", return_value=1000.0):
            service.gc_collect_tasks()
        self.assertIn(task.uid, service._spawned_missing_since)

        service.backend.iter_all_tasks.return_value = []
        with patch("karton.system.system.time.monotonic", return_value=1050.0):
            service.gc_collect_tasks()
        self.assertNotIn(task.uid, service._spawned_missing_since)
        service.backend.delete_tasks.assert_not_called()
