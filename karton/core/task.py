import enum
import json
import time
import uuid
import warnings
from collections.abc import Callable, Iterator
from contextvars import ContextVar
from typing import (
    Any,
    NotRequired,
    Optional,
    TypedDict,
)

import msgspec

from . import query
from .resource import ResourceBase, ResourceData
from .utils import recursive_iter, recursive_iter_with_keys, recursive_map

current_task: ContextVar[Optional["Task"]] = ContextVar("current_task")
HEADERS_PERSISTENT_COMPAT_KEY = "__headers_persistent"


def get_current_task() -> Optional["Task"]:
    return current_task.get(None)


def set_current_task(task: Optional["Task"]):
    current_task.set(task)


class TaskState(enum.Enum):
    DECLARED = "Declared"  # Task declared in TASKS_QUEUE
    SPAWNED = "Spawned"  # Task spawned into subsystem queue
    STARTED = "Started"  # Task is running in subsystem
    FINISHED = "Finished"  # Task finished (ready to forget)
    CRASHED = "Crashed"  # Task crashed


class TaskPriority(enum.Enum):
    HIGH = "high"
    NORMAL = "normal"
    LOW = "low"


def root_uid_from_task_uid(uid: str) -> str:
    """
    Extracts the root uid from a task uid e.g.
    for {12345678-1234-1234-1234-12345678abcd}:abcdef89-1234-1234-1234-12345678abcd
    returns 12345678-1234-1234-1234-12345678abcd. Works only for 5.4.0+ UIDs
    """
    return uid.split("}:")[0][1:]


def map_resource_data(obj: Any, mapper: Callable[[ResourceData], ResourceBase]) -> Any:
    return recursive_map(
        lambda el: (
            mapper(el["__karton_resource__"])
            if type(el) is dict and "__karton_resource__" in el
            else el
        ),
        obj,
    )


def serialize_resources(obj: Any) -> Any:
    """
    Serializes ResourceBase objects from payload bag into __karton_resource__ entries
    """
    if type(obj) is dict:
        return {k: serialize_resources(v) for k, v in obj.items()}
    elif type(obj) is list or type(obj) is tuple:
        return [serialize_resources(v) for v in obj]
    elif isinstance(obj, ResourceBase):
        return {"__karton_resource__": obj.to_dict()}
    else:
        return obj


class TaskData(TypedDict):
    """
    Serialized task representation, used for storing tasks in Redis collections
    """

    uid: str
    root_uid: str
    parent_uid: str | None
    orig_uid: str | None
    headers: dict[str, Any]
    # NotRequired: compatibility with <5.2.0
    headers_persistent: NotRequired[dict[str, Any]]
    payload: dict[str, Any]
    payload_persistent: dict[str, Any]
    error: list[str] | None
    priority: str
    status: str
    last_update: float


class Task:
    """
    Task representation with headers and resources.

    :param headers: Routing information for other systems, this is what allows for \
                    evaluation of given system usefulness for given task. \
                    Systems filter by these.
    :param payload: Any instance of :py:class:`dict` - contains resources \
                    and additional informations
    :param headers_persistent: Persistent headers for whole task subtree, \
                               propagated from initial task.
    :param payload_persistent: Persistent payload set for whole task subtree, \
                               propagated from initial task
    :param priority: Priority of whole task subtree, \
                     propagated from initial task like `payload_persistent`
    :param parent_uid: Id of a routed task that has created this task by a karton with \
                       :py:meth:`.send_task`
    :param root_uid: Id of an unrouted task that is the root of this \
        task's analysis tree
    :param orig_uid: Id of an unrouted (or crashed routed) task that was forked to \
                     create this task
    :param uid: This tasks unique identifier
    :param error: Traceback of a exception that happened while performing this task
    """

    __slots__ = (
        "_headers_persistent_keys",
        "_parent_token",
        "_token",
        "error",
        "headers",
        "last_update",
        "orig_uid",
        "parent_uid",
        "payload",
        "payload_persistent",
        "priority",
        "root_uid",
        "status",
        "uid",
    )

    def __init__(
        self,
        headers: dict[str, Any],
        payload: dict[str, Any] | None = None,
        headers_persistent: dict[str, Any] | None = None,
        payload_persistent: dict[str, Any] | None = None,
        priority: TaskPriority | None = None,
        parent_uid: str | None = None,
        root_uid: str | None = None,
        orig_uid: str | None = None,
        uid: str | None = None,
        error: list[str] | None = None,
        _status: TaskState | None = None,
        _last_update: float | None = None,
        _token: str | None = None,
    ) -> None:
        payload = payload or {}
        payload_persistent = payload_persistent or {}
        headers_persistent = headers_persistent or {}

        if not isinstance(payload, dict):
            raise ValueError("Payload should be an instance of a dict")
        if not isinstance(payload_persistent, dict):
            raise ValueError("Persistent payload should be an instance of a dict")
        if not isinstance(headers_persistent, dict):
            raise ValueError("Persistent headers should be an instance of a dict")

        if uid is None:
            task_uid = str(uuid.uuid4())
            if root_uid is None:
                self.root_uid = task_uid
            else:
                self.root_uid = root_uid
            # New-style UID format introduced in v5.4.0
            # {12345678-1234-1234-1234-12345678abcd}:12345678-1234-1234-1234-12345678abcd
            self.uid = f"{{{self.root_uid}}}:{task_uid}"
        else:
            self.uid = uid
            if root_uid is None:
                raise ValueError("root_uid cannot be None when uid is not None")
            self.root_uid = root_uid

        self.orig_uid = orig_uid
        self.parent_uid = parent_uid

        self.error = error
        self.headers = {**headers, **headers_persistent}
        self._headers_persistent_keys = set(headers_persistent.keys())
        self.status = _status or TaskState.DECLARED

        self.last_update: float = _last_update or time.time()
        self.priority = priority or TaskPriority.NORMAL

        self.payload = dict(payload)
        self.payload_persistent = dict(payload_persistent)
        # Bound tokens for KartonGatewayBackend
        self._token: str | None = _token
        self._parent_token: str | None = None

    @property
    def headers_persistent(self) -> dict[str, Any]:
        return {k: v for k, v in self.headers.items() if self.is_header_persistent(k)}

    @property
    def receiver(self) -> str | None:
        return self.headers.get("receiver")

    @property
    def task_uid(self) -> str:
        return self.fquid_to_uid(self.uid)

    @property
    def token(self) -> str | None:
        return self._token

    @property
    def parent_token(self) -> str | None:
        return self._parent_token

    @staticmethod
    def fquid_to_uid(fquid: str) -> str:
        """
        Gets task uid from fully-qualified fquid ({root_uid}:task_uid)

        :return: Task uid
        """
        if ":" not in fquid:
            return fquid
        return fquid.split(":")[-1]

    def bind_token(self, token: str) -> None:
        """
        Binds task with gateway token.

        Internal function for use by Gateway backend.

        :meta private:
        """
        self._token = token

    def fork_task(self) -> "Task":
        """
        Fork task to transfer single task to many queues (but use different UID).

        Internal function for use by karton-system

        :return: Forked copy of the original task

        :meta private:
        """
        new_task = Task(
            headers=self.headers,
            headers_persistent=self.headers_persistent,
            payload=self.payload,
            payload_persistent=self.payload_persistent,
            priority=self.priority,
            parent_uid=self.parent_uid,
            root_uid=self.root_uid,
            orig_uid=self.uid,
        )
        return new_task

    def derive_task(self, headers: dict[str, Any]) -> "Task":
        """
        Creates copy of task with different headers,
        useful for proxying resource with added metadata.

        .. code-block:: python

            class MZClassifier(Karton):
                identity = "karton.mz-classifier"
                filters = {
                    "type": "sample",
                    "kind": "raw"
                }

                def process(self, task: Task) -> None:
                    sample = task.get_resource("sample")
                    if sample.content.startswith(b"MZ"):
                        self.log.info("MZ detected!")
                        task = task.derive_task({
                            "type": "sample",
                            "kind": "exe"
                        })
                        self.send_task(task)
                    self.log.info("Not a MZ :<")

        .. versionchanged:: 3.0.0

            Moved from static method to regular method:

            :code:`Task.derive_task(headers, task)` must be
            ported to :code:`task.derive_task(headers)`

        :param headers: New headers for the task
        :return: Copy of task with new headers
        """
        new_task = Task(
            headers=headers,
            headers_persistent=self.headers_persistent,
            payload=self.payload,
            payload_persistent=self.payload_persistent,
        )
        return new_task

    def matches_filters(
        self, filters: list[dict[str, Any]], _egress: bool = False
    ) -> bool:
        """
        Check if a task matches the given filters

        :param filters: Filters to check
        :param _egress: |
            Internal flag, may be removed in future versions. If True,
            the deprecated distribution of filter conditions over list
            header values is turned off: list values are matched as whole
            values. Used for egress filtering.

        .. versionchanged:: 6.1.2
            The deprecated matching of filter conditions against single
            elements of list header values is turned off for egress
            filtering (:code:`_egress=True`).
        """
        filters_query = query.convert(filters, _enable_list_match=not _egress)
        return filters_query.match(self.headers)

    def set_task_parent(self, parent: "Task"):
        """
        Bind existing Task to parent task

        :param parent: Task to bind to

        :meta private:
        """
        self.parent_uid = parent.uid
        self.root_uid = parent.root_uid
        self.uid = f"{{{self.root_uid}}}:{self.task_uid}"
        self._parent_token = parent._token

    def merge_persistent_payload(self, other_task: "Task") -> None:
        """
        Merge persistent payload from another task

        :param other_task: Task from which to merge persistent payload

        :meta private:
        """
        for name, content in other_task.payload_persistent.items():
            self.payload_persistent[name] = content
            if name in self.payload:
                # Delete conflicting non-persistent payload
                del self.payload[name]

    def merge_persistent_headers(self, other_task: "Task") -> None:
        """
        Merge persistent headers from another task

        :param other_task: Task from which to merge persistent headers

        :meta private:
        """
        self.headers.update(other_task.headers_persistent)
        self._headers_persistent_keys = self._headers_persistent_keys.union(
            other_task._headers_persistent_keys
        )

    def to_dict(self) -> TaskData:
        """
        Transform task data into dictionary
        :return: Task data dictionary

        :meta private:
        """
        headers_persistent = self.headers_persistent
        payload = serialize_resources(self.payload)
        payload_persistent = {
            **serialize_resources(self.payload_persistent),
            # Compatibility with Karton <5.2.0
            # Consumers <5.2.0 are not merging headers_persistent
            # from previous task, so we need to hide it there to
            # let karton-system fix it for us during deserialization
            HEADERS_PERSISTENT_COMPAT_KEY: headers_persistent,
        }

        return {
            "uid": self.uid,
            "root_uid": self.root_uid,
            "parent_uid": self.parent_uid,
            "orig_uid": self.orig_uid,
            "status": self.status.value,
            "priority": self.priority.value,
            "last_update": self.last_update,
            "payload": payload,
            "payload_persistent": payload_persistent,
            "headers": self.headers,
            "headers_persistent": headers_persistent,
            "error": self.error,
        }

    def serialize(self, indent: int | None = None) -> str:
        """
        Serialize task data into JSON string
        :param indent: Indent to use while serializing
        :return: Serialized task data

        :meta private:
        """
        return json.dumps(
            self.to_dict(),
            indent=indent,
            sort_keys=True,
        )

    def walk_payload_bags(self) -> Iterator[tuple[dict[str, Any], str, Any]]:
        """
        Iterate over all payload bags and direct payloads contained in them

        Generates tuples (payload_bag, key, value)

        :return: An iterator over all task payload bags
        """
        for payload_bag in [self.payload, self.payload_persistent]:
            for key, value in payload_bag.items():
                yield payload_bag, key, value

    def walk_payload_items(self) -> Iterator[tuple[str, Any]]:
        """
        Iterate recursively over all payload items

        Generates tuples (path, value).

        :return: An iterator over all task payload values
        """
        yield from recursive_iter_with_keys(self.payload, "payload")
        yield from recursive_iter_with_keys(
            self.payload_persistent, "payload_persistent"
        )

    def transform_payload_bags(self, func: Callable[[Any], Any]) -> None:
        """
        Recursively transform contents of all payload bags and payloads
        contained in them

        :meta private:
        """
        self.payload, self.payload_persistent = recursive_map(
            func, [self.payload, self.payload_persistent]
        )

    def iterate_resources(self) -> Iterator[ResourceBase]:
        """
        Get list of resource objects bound to Task

        .. versionchanged: 5.0.0
            Returns Resource values instead of tuples (key, value)

        :return: An iterator over all task resources
        """
        for element in recursive_iter([self.payload, self.payload_persistent]):
            if isinstance(element, ResourceBase):
                yield element

    @staticmethod
    def from_dict(
        data: TaskData,
        resource_unserializer: Callable[[ResourceData], ResourceBase] | None = None,
        task_token: str | None = None,
    ) -> "Task":
        """
        Unserialize Task instance from dict representation

        :param data: Task dict data
        :param resource_unserializer: |
            Resource factory used for deserialization of __karton_resource__
            dictionary values. If None (default), resources are not deserialized.
        :param task_token: |
            Task token got from KartonGatewayBackend
        :return: Unserialized Task object

        :meta private:
        """
        payload, payload_persistent = data["payload"], data["payload_persistent"]
        # Compatibility with Karton <5.2.0
        # headers_persistent may be carried by part of payload_persistent
        # In that case, treat it as a fallback when headers_persistent key
        # is missing and then remove it from payload_persistent
        if HEADERS_PERSISTENT_COMPAT_KEY in payload_persistent:
            headers_persistent_fallback = payload_persistent[
                HEADERS_PERSISTENT_COMPAT_KEY
            ]
            payload_persistent = {
                key: value
                for key, value in payload_persistent.items()
                if key != HEADERS_PERSISTENT_COMPAT_KEY
            }
        else:
            headers_persistent_fallback = None
        headers_persistent = data.get("headers_persistent", headers_persistent_fallback)

        if resource_unserializer is not None:
            payload, payload_persistent = map_resource_data(
                (payload, payload_persistent), mapper=resource_unserializer
            )

        return Task(
            data["headers"],
            headers_persistent=headers_persistent,
            uid=data["uid"],
            root_uid=data["root_uid"],
            parent_uid=data["parent_uid"],
            orig_uid=data["orig_uid"],
            payload=payload,
            payload_persistent=payload_persistent,
            error=data["error"],
            priority=TaskPriority(data["priority"]),
            _status=TaskState(data["status"]),
            _last_update=data["last_update"],
            _token=task_token,
        )

    @staticmethod
    def unserialize(
        data: str | bytes,
        resource_unserializer: Callable[[ResourceData], ResourceBase] | None = None,
        task_token: str | None = None,
    ) -> "Task":
        """
        Unserialize Task instance from JSON string

        :param data: JSON-serialized task
        :param resource_unserializer: |
            Resource factory used for deserialization of __karton_resource__
            dictionary values.
        :param task_token: |
            Task token got from KartonGatewayBackend
        :return: Unserialized Task object

        :meta private:
        """
        if not isinstance(data, str):
            data = data.decode("utf8")

        try:
            task_data = msgspec.json.decode(data)
        except msgspec.DecodeError:
            # Fallback, in case msgspec raises exception during loading
            # This may happen for values outside of strict JSON that are
            # emitted by Python json (NaN, Infinity, lone surrogates)
            task_data = json.loads(data)
        return Task.from_dict(
            task_data,
            resource_unserializer=resource_unserializer,
            task_token=task_token,
        )

    def __repr__(self) -> str:
        return self.serialize()

    def add_payload(self, name: str, content: Any, persistent: bool = False) -> None:
        """
        Add payload to task

        :param name: Name of the payload
        :param content: Payload to be added
        :param persistent: Flag if the payload should be persistent
        """
        if name in self.payload:
            raise ValueError("Payload already exists")

        if name in self.payload_persistent:
            raise ValueError("Payload already exists in persistent payloads")

        if not persistent:
            self.payload[name] = content
        else:
            self.payload_persistent[name] = content

    def add_resource(
        self, name: str, resource: ResourceBase, persistent: bool = False
    ) -> None:
        """
        Add resource to task.

        Alias for :py:meth:`add_payload`

        .. deprecated:: 3.0.0
           Use :meth:`add_payload` instead.

        :param name: Name of the resource
        :param resource: Resource to be added
        :param persistent: Flag if the resource should be persistent
        """
        warnings.warn(
            "add_resource is deprecated, use add_payload instead",
            DeprecationWarning,
            stacklevel=2,
        )
        self.add_payload(name, resource, persistent)

    def get_payload(self, name: str, default: Any = None) -> Any:
        """
        Get payload from task

        :param name: name of the payload
        :param default: Value to be returned if payload is not present
        :return: Payload content
        """
        if name in self.payload_persistent:
            return self.payload_persistent[name]
        return self.payload.get(name, default)

    def get_resource(self, name: str) -> ResourceBase:
        """
        Get resource from task.

        Ensures that payload contains an Resource object.
        If not - raises :class:`TypeError`

        :param name: Name of the resource to get
        :return: :py:class:`karton.ResourceBase` - resource with given name
        """
        resource = self.get_payload(name)
        if not isinstance(resource, ResourceBase):
            raise TypeError("Resource was expected but not found")
        return resource

    def remove_payload(self, name: str) -> None:
        """
        Removes payload for the task

        If payload doesn't exist or is persistent - raises KeyError

        :param name: Payload name to be removed
        """
        del self.payload[name]

    def has_payload(self, name: str) -> bool:
        """
        Checks whether payload exists

        :param name: Name of the payload to be checked
        :return: If tasks payload contains a value with given name
        """
        return name in self.payload or name in self.payload_persistent

    def is_header_persistent(self, name: str) -> bool:
        """
        Checks whether header exists and is persistent

        :param name: Name of the header to be checked
        :return: If tasks header with given name is persistent
        """
        return name in self._headers_persistent_keys

    def is_payload_persistent(self, name: str) -> bool:
        """
        Checks whether payload exists and is persistent

        :param name: Name of the payload to be checked
        :return: If tasks payload with given name is persistent
        """
        return name in self.payload_persistent
