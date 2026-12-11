import argparse
import time

from karton.core import query
from karton.core.__version__ import __version__
from karton.core.backend import KartonBind, KartonMetrics
from karton.core.backend.direct import (
    KARTON_FINISHED_ROOT_TASKS_HSET,
    KARTON_ROOT_TASKS_REMOVAL_READY_HSET,
    KARTON_TASKS_QUEUE,
    KartonBackend,
)
from karton.core.base import KartonServiceBase
from karton.core.config import Config
from karton.core.task import Task, TaskState
from karton.core.utils import StrictClassMethod


class SystemService(KartonServiceBase):
    """
    Karton message broker.
    """

    identity = "karton.system"
    version = __version__
    backend: KartonBackend
    _backend_factory = KartonBackend

    CRASH_STARTED_TASKS_ON_TIMEOUT = False
    GC_INTERVAL = 3 * 60
    TASK_DISPATCHED_TIMEOUT = 24 * 3600
    TASK_STARTED_TIMEOUT = 24 * 3600
    TASK_CRASHED_TIMEOUT = 3 * 24 * 3600
    TASK_TRACKING_TTL = 30 * 24 * 3600
    FINISHED_ROOT_TASKS_REPORT_TIMEOUT = 30 * 24 * 3600

    def __init__(self, config: Config | None) -> None:
        super().__init__(config=config)
        self.gc_interval = self.config.getint("system", "gc_interval", self.GC_INTERVAL)
        self.task_dispatched_timeout = self.config.getint(
            "system", "task_dispatched_timeout", self.TASK_DISPATCHED_TIMEOUT
        )
        self.task_started_timeout = self.config.getint(
            "system", "task_started_timeout", self.TASK_STARTED_TIMEOUT
        )
        self.task_crashed_timeout = self.config.getint(
            "system", "task_crashed_timeout", self.TASK_CRASHED_TIMEOUT
        )
        self.finished_root_tasks_report_timeout = self.config.getint(
            "system",
            "finished_root_tasks_report_timeout",
            self.FINISHED_ROOT_TASKS_REPORT_TIMEOUT,
        )
        self.enable_gc = self.config.getboolean("system", "enable_gc", True)
        self.enable_router = self.config.getboolean("system", "enable_router", True)
        self.crash_started_tasks_on_timeout = self.config.getboolean(
            "system", "crash_started_tasks_on_timeout", False
        )
        self.enable_null_version_deletion = self.config.getboolean(
            "system", "enable_null_version_deletion", False
        )
        self.enable_task_tracking = self.config.getboolean(
            "system", "enable_task_tracking", True
        )
        self.task_tracking_ttl = self.config.getint(
            "system", "task_tracking_ttl", self.TASK_TRACKING_TTL
        )

        self.last_gc_trigger = time.time()

    def _log_config(self):
        self.log.info(
            "Effective config:\n"
            " gc_interval:\t%s\n"
            " task_dispatched_timeout:\t%s\n"
            " task_started_timeout:\t%s\n"
            " task_crashed_timeout:\t%s\n"
            " finished_root_tasks_report_timeout:\t%s\n"
            " enable_gc:\t%s\n"
            " enable_router:\t%s\n"
            " enable_null_version_deletion:\t%s\n"
            " enable_task_tracking:\t%s\n"
            " task_tracking_ttl:\t%s\n"
            " crash_started_tasks_on_timeout:\t%s",
            self.gc_interval,
            self.task_dispatched_timeout,
            self.task_started_timeout,
            self.task_crashed_timeout,
            self.finished_root_tasks_report_timeout,
            self.enable_gc,
            self.enable_router,
            self.enable_null_version_deletion,
            self.enable_task_tracking,
            self.task_tracking_ttl,
            self.crash_started_tasks_on_timeout,
        )

    def gc_collect_resources(self) -> None:
        # Collects unreferenced resources left in object storage
        karton_bucket = self.backend.default_bucket_name
        resources_to_remove = self.backend.list_object_versions(karton_bucket)
        # Note: it is important to get list of resources before getting list of tasks!
        # Task is created before resource upload to lock the reference to the resource.
        tasks = self.backend.iter_all_tasks()
        for task in tasks:
            for resource in task.iterate_resources():
                # If resource is referenced by task: remove it from set
                if (
                    resource.bucket == karton_bucket
                    and resource.uid in resources_to_remove
                ):
                    del resources_to_remove[resource.uid]
        # Remove unreferenced resources
        if resources_to_remove:
            self.backend.remove_object_versions(
                karton_bucket,
                resources_to_remove,
                explicit_version_null=self.enable_null_version_deletion,
            )

    def gc_collect_tasks(self) -> None:
        self.log.debug("GC: gc_collect_tasks started")
        # Collects finished tasks
        root_tasks = set()
        running_root_tasks = set()
        unrouted_task_uids = self.backend.get_task_ids_from_queue(KARTON_TASKS_QUEUE)

        current_time = time.time()
        to_delete = []
        to_crash = []

        queues_to_clear = set()
        online_consumers = self.backend.get_online_identities()
        for bind in self.backend.get_binds():
            identity = bind.identity
            if identity not in online_consumers and not bind.persistent:
                # If offline and not persistent: mark queue to be removed
                queues_to_clear.add(identity)
                self.log.info("Non-persistent: removing bind %s", identity)
                self.backend.unregister_bind(identity)
                self.backend.delete_consumer_queues(identity)

        for task in self.backend.iter_all_tasks(parse_resources=False):
            root_tasks.add(task.root_uid)
            if task.receiver in queues_to_clear:
                to_delete.append(task)
                self.log.info(
                    "Task %s is abandoned by inactive non-persistent consumer."
                    "Killed. (receiver: %s)",
                    task.uid,
                    task.headers.get("receiver", "<unknown>"),
                )
            elif (
                task.status == TaskState.DECLARED
                and task.uid not in unrouted_task_uids
                and task.last_update is not None
                and current_time > task.last_update + self.task_dispatched_timeout
            ):
                to_delete.append(task)
                self.log.error(
                    "Task %s is in Dispatched state more than %d seconds. "
                    "Killed. (origin: %s)",
                    task.uid,
                    self.task_dispatched_timeout,
                    task.headers.get("origin", "<unknown>"),
                )
            elif (
                task.status == TaskState.STARTED
                and task.last_update is not None
                and current_time > task.last_update + self.task_started_timeout
            ):
                if self.crash_started_tasks_on_timeout:
                    to_crash.append(task)
                    self.log.error(
                        "Task %s is in Started state more than %d seconds. "
                        "Crashed. (receiver: %s)",
                        task.uid,
                        self.task_started_timeout,
                        task.headers.get("receiver", "<unknown>"),
                    )
                else:
                    to_delete.append(task)
                    self.log.error(
                        "Task %s is in Started state more than %d seconds. "
                        "Killed. (receiver: %s)",
                        task.uid,
                        self.task_started_timeout,
                        task.headers.get("receiver", "<unknown>"),
                    )
            elif task.status == TaskState.FINISHED:
                to_delete.append(task)
                self.log.debug("GC: Finished task %s", task.uid)
            elif (
                task.status == TaskState.CRASHED
                and task.last_update is not None
                and current_time > task.last_update + self.task_crashed_timeout
            ):
                to_delete.append(task)
                self.log.debug(
                    "GC: Task %s is in Crashed state more than %d seconds. "
                    "Killed. (receiver: %s)",
                    task.uid,
                    self.task_crashed_timeout,
                    task.headers.get("receiver", "<unknown>"),
                )
            else:
                running_root_tasks.add(task.root_uid)

        if to_delete:
            to_increment = [
                task.headers.get("receiver", "unknown") for task in to_delete
            ]
            self.backend.delete_tasks(to_delete)
            self.backend.increment_metrics_list(
                KartonMetrics.TASK_GARBAGE_COLLECTED, to_increment
            )
        if to_crash:
            to_increment = [
                task.headers.get("receiver", "unknown") for task in to_crash
            ]
            for task in to_crash:
                task.error = [
                    (
                        "This task was STARTED too long (TASK_STARTED_TIMEOUT), "
                        "so status was changes to CRASHED."
                    )
                ]
                self.backend.set_task_status(task, TaskState.CRASHED)
            self.backend.increment_metrics_list(
                KartonMetrics.TASK_CRASHED, to_increment
            )

        # TODO: the snapshot this pass is based on can be stale - a task tree restarted
        # while the snapshot was being taken gets reported as finished while it is
        # processing again, and the consumer may already be deleting it. A truly airtight
        # check would require an atomic report-with-revalidation (a script executed by Redis).
        for finished_root_task in root_tasks.difference(running_root_tasks):
            self.log.debug("GC: Finished root task %s", finished_root_task)
            self.backend.redis.hsetnx(
                KARTON_FINISHED_ROOT_TASKS_HSET, finished_root_task, int(time.time())
            )

        if self.finished_root_tasks_report_timeout > 0:
            current_unix_time = int(time.time())
            for root_task_uid, finished_at in self.backend.redis.hgetall(
                KARTON_FINISHED_ROOT_TASKS_HSET
            ).items():
                finished_at = int(finished_at)
                if (
                    current_unix_time
                    > finished_at + self.finished_root_tasks_report_timeout
                ):
                    self.log.info(
                        "GC: Root task %s finished %d seconds ago, ready for removal",
                        root_task_uid,
                        current_unix_time - finished_at,
                    )
                    # HSET first, HDEL second: if we get interrupted in between, the next
                    # GC pass converges (the entry is present in both hashes and gets
                    # promoted again). The other order could lose the entry forever.
                    self.backend.redis.hset(
                        KARTON_ROOT_TASKS_REMOVAL_READY_HSET, root_task_uid, finished_at
                    )
                    self.backend.redis.hdel(
                        KARTON_FINISHED_ROOT_TASKS_HSET, root_task_uid
                    )

        self.log.debug("GC: gc_collect_tasks ended")

    def gc_collect(self) -> None:
        if time.time() > (self.last_gc_trigger + self.gc_interval):
            try:
                self.gc_collect_tasks()
                self.gc_collect_resources()
            except Exception:
                self.log.exception("GC: Exception during garbage collection")
            self.last_gc_trigger = time.time()

    def route_task(self, task: Task, binds: list[KartonBind]) -> None:
        # Performs routing of task
        self.log.info("[%s] Processing task %s", task.root_uid, task.task_uid)
        # if enabled, store the producer-task relationship in redis for task tracking
        if self.enable_task_tracking:
            self.backend.log_identity_output(
                task.headers.get("origin", "unknown"),
                task.headers,
                self.task_tracking_ttl,
            )

        pipe = self.backend.make_pipeline()
        for bind in binds:
            identity = bind.identity
            try:
                is_match = task.matches_filters(bind.filters)
            except query.QueryError:
                self.log.error("Task matching failed - invalid filters?")
                continue
            if is_match:
                routed_task = task.fork_task()
                routed_task.status = TaskState.SPAWNED
                routed_task.last_update = time.time()
                routed_task.headers.update({"receiver": identity})
                self.backend.register_task(routed_task, pipe=pipe)
                self.backend.produce_routed_task(identity, routed_task, pipe=pipe)
                self.backend.increment_metrics(
                    KartonMetrics.TASK_ASSIGNED, identity, pipe=pipe
                )
        pipe.execute()

    def handle_tasks(self, task_uids: list[str]) -> None:
        tasks = self.backend.get_tasks(task_uids)
        binds = self.backend.get_binds()
        for task in tasks:
            if task is None:
                raise RuntimeError(
                    "Task disappeared while popping, this should never happen"
                )

            self.route_task(task, binds)
            task.last_update = time.time()
            task.status = TaskState.FINISHED
            # Directly update the unrouted task status to be finished
        self.backend.register_tasks(tasks)

    def process_routing(self) -> None:
        # Timeout must be shorter than self.gc_interval,
        # but not too long allowing graceful shutdown
        data = self.backend.consume_queues([KARTON_TASKS_QUEUE], timeout=5)
        if data:
            queue, body = data
            if not isinstance(body, str):
                body = body.decode("utf-8")
            if queue == KARTON_TASKS_QUEUE:
                tasks = [body] + self.backend.consume_queues_batch(queue, max_count=100)
                self.handle_tasks(tasks)

    def loop(self) -> None:
        self._log_config()
        self.log.info("Manager %s started", self.identity)

        with self.graceful_killer():
            while not self.shutdown:
                if self.enable_router:
                    # This will wait for up to 5s, so this is not a busy loop
                    self.process_routing()
                if self.enable_gc:
                    # This will only do anything once every self.gc_interval seconds
                    self.gc_collect()
                    if not self.enable_router:
                        time.sleep(1)  # Avoid a busy loop

    @classmethod
    def args_parser(cls) -> argparse.ArgumentParser:
        parser = super().args_parser()
        parser.add_argument(
            "--setup-bucket", action="store_true", help="Create missing bucket in S3"
        )
        # store_false defaults to True, we intentionally want None there
        parser.add_argument(
            "--disable-gc",
            action="store_const",
            const=False,
            dest="enable_gc",
            help="Do not run GC in this instance",
        )
        parser.add_argument(
            "--disable-router",
            action="store_const",
            const=False,
            dest="enable_router",
            help="Do not run task routing in this instance",
        )
        parser.add_argument(
            "--gc-interval",
            type=int,
            help="Garbage collection interval",
        )
        parser.add_argument(
            "--task-dispatched-timeout",
            help="Timeout for non-enqueued tasks stuck in Dispatched state "
            "(non-graceful shutdown of producer)",
        )
        parser.add_argument(
            "--task-started-timeout",
            help="Timeout for non-enqueued tasks stuck in Started state "
            "(non-graceful shutdown of consumer)",
        )
        parser.add_argument(
            "--task-crashed-timeout", help="Timeout for tasks in Crashed state"
        )
        parser.add_argument(
            "--finished-root-tasks-report-timeout",
            help="Timeout after which a root task tree without running tasks gets reported as "
            "ready for removal (0 disables the reporting)",
        )
        parser.add_argument(
            "--crash-started-task-on-timeout",
            action="store_const",
            dest="crash_started_tasks",
            help="Crash Started tasks on timeout instead of deleting",
        )
        return parser

    @classmethod
    def config_from_args(cls, config: Config, args: argparse.Namespace):
        super().config_from_args(config, args)

        config.load_from_dict(
            {
                "system": {
                    "enable_gc": args.enable_gc,
                    "enable_router": args.enable_router,
                    "crash_started_tasks_on_timeout": args.crash_started_tasks,
                    "gc_interval": args.gc_interval,
                    "task_dispatched_timeout": args.task_dispatched_timeout,
                    "task_started_timeout": args.task_started_timeout,
                    "task_crashed_timeout": args.task_crashed_timeout,
                    "finished_root_tasks_report_timeout": args.finished_root_tasks_report_timeout,
                }
            }
        )

    def ensure_bucket_exists(self, create: bool) -> bool:
        bucket_name = self.backend.default_bucket_name
        bucket_exists = self.backend.check_bucket_exists(bucket_name, create=create)
        if not bucket_exists:
            if create:
                self.log.info("Bucket %s was missing. Created a new one.", bucket_name)
            else:
                self.log.error(
                    "Bucket %s is missing! If you're sure that name is correct and "
                    "you don't want to create it manually, use --setup-bucket option",
                    bucket_name,
                )
                return False
        return True

    @StrictClassMethod
    def main(cls) -> None:
        parser = cls.args_parser()
        args = parser.parse_args()
        service = cls.karton_from_args(args)

        if not service.ensure_bucket_exists(args.setup_bucket):
            # If bucket doesn't exist without --setup-bucket: quit
            return

        service.loop()
