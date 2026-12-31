import uuid
from typing import Any, Literal

from pydantic import BaseModel, Field, RootModel

from karton.core.backend import KartonBind
from karton.core.task import TaskPriority, TaskState

# Dict[Never, Never] would be better but is not supported by Pydantic
# https://github.com/pydantic/pydantic/issues/9731
EmptyDict = dict

# WebSocket close reason used (with code 1000) when gateway closes an idle connection.
# Client relies on it to recognize requests that are safe to retry: gateway closes
# with this reason only while waiting for the next request, never while processing one.
# Changing this value breaks retries in already released clients.
IDLE_CLOSE_REASON = "Connection was idle"


class ErrorResponseMessage(BaseModel):
    code: str
    error_message: str


class ErrorResponse(BaseModel):
    response: Literal["error"] = "error"
    message: ErrorResponseMessage


class SuccessResponse(BaseModel):
    response: Literal["success"] = "success"
    message: EmptyDict = Field(default_factory=dict)


class HelloResponseMessage(BaseModel):
    server_version: str


class HelloResponse(BaseModel):
    response: Literal["hello"] = "hello"
    message: HelloResponseMessage


class HelloRequestMessage(BaseModel):
    identity: str = Field(..., min_length=1)
    library_version: str
    instance_id: uuid.UUID
    service_version: str | None
    debug: bool
    auth_tokens: list[str] = Field(default_factory=list)
    close_on_idle: bool = False


class HelloRequest(BaseModel):
    request: Literal["hello"] = "hello"
    message: HelloRequestMessage


class BindRequestMessage(BaseModel):
    info: str | None
    filters: list[dict[str, Any]]
    persistent: bool
    is_async: bool


class BindRequest(BaseModel):
    request: Literal["bind"] = "bind"
    message: BindRequestMessage


class BindResponseMessage(BaseModel):
    old_bind: KartonBind | None
    bind_id: str


class BindResponse(BaseModel):
    response: Literal["bind"] = "bind"
    message: BindResponseMessage


class NewTaskParameters(BaseModel):
    headers: dict[str, Any]
    payload: dict[str, Any]
    headers_persistent: dict[str, Any]
    payload_persistent: dict[str, Any]
    priority: TaskPriority


class DeclaredResourceSpec(BaseModel):
    """
    Gateway-specific resource schema for __karton_resource__ keys passed via
    NewTaskParameters.payload and NewTaskParameters.payload_persistent
    """

    uid: str
    name: str
    size: int
    metadata: dict[str, Any]
    sha256: str
    bucket: str | None = None
    to_upload: bool = False


class ValidatedDeclaredResourceSpec(DeclaredResourceSpec):
    """
    Validated and mapped resource schema. Declared UIDs for default bucket are
    treated only as a reference and they are not used directly as an object name.

    Direct UID specification is allowed only for "foreign" resources and Karton
    service must be explicitly authorized to specify them.
    """

    bucket: str
    server_uid: str


class DeclareTaskRequestMessage(BaseModel):
    task: NewTaskParameters
    parent_token: str | None = None


class DeclareTaskRequest(BaseModel):
    request: Literal["declare_task"] = "declare_task"
    message: DeclareTaskRequestMessage


class ResourceUrl(BaseModel):
    uid: str
    url: str
    bucket: str


class TaskDeclaredResponseMessage(BaseModel):
    uid: str
    token: str
    upload_urls: list[ResourceUrl]


class TaskDeclaredResponse(BaseModel):
    response: Literal["task_declared"] = "task_declared"
    message: TaskDeclaredResponseMessage


class SendTaskRequestMessage(BaseModel):
    token: str


class SendTaskRequest(BaseModel):
    request: Literal["send_task"] = "send_task"
    message: SendTaskRequestMessage


class SetTaskStatusRequestMessage(BaseModel):
    token: str
    status: TaskState
    error: list[str] | None = None


class SetTaskStatusRequest(BaseModel):
    request: Literal["set_task_status"] = "set_task_status"
    message: SetTaskStatusRequestMessage


class GetTaskRequestMessage(BaseModel):
    bind_id: str


class GetTaskRequest(BaseModel):
    request: Literal["get_task"] = "get_task"
    message: GetTaskRequestMessage


class IncomingTask(BaseModel):
    uid: str
    parent_uid: str | None
    orig_uid: str | None
    headers: dict[str, Any]
    payload: dict[str, Any]
    headers_persistent: dict[str, Any]
    payload_persistent: dict[str, Any]
    priority: TaskPriority


class TaskResponseMessage(BaseModel):
    task: IncomingTask
    token: str
    download_urls: list[ResourceUrl]


class TaskResponse(BaseModel):
    response: Literal["task"] = "task"
    message: TaskResponseMessage


class SendLogRequestMessage(BaseModel):
    log_record: dict[str, Any]
    logger_name: str
    level: str


class SendLogRequest(BaseModel):
    request: Literal["send_log"] = "send_log"
    message: SendLogRequestMessage


class LogSentResponseMessage(BaseModel):
    was_received: bool


class LogSentResponse(BaseModel):
    response: Literal["log_sent"] = "log_sent"
    message: LogSentResponseMessage


class SubscribeLogsRequestMessage(BaseModel):
    logger_filter: str | None
    level: str | None


class SubscribeLogsRequest(BaseModel):
    request: Literal["subscribe_logs"] = "subscribe_logs"
    message: SubscribeLogsRequestMessage


class LogResponseMessage(BaseModel):
    log_record: dict[str, Any]


class LogResponse(BaseModel):
    response: Literal["log"] = "log"
    message: LogResponseMessage


type RequestType = (
    HelloRequest
    | BindRequest
    | DeclareTaskRequest
    | SendTaskRequest
    | SetTaskStatusRequest
    | GetTaskRequest
    | SendLogRequest
    | SubscribeLogsRequest
)


class Request(RootModel):
    root: RequestType = Field(discriminator="request")


type ResponseType = (
    ErrorResponse
    | SuccessResponse
    | HelloResponse
    | BindResponse
    | TaskDeclaredResponse
    | TaskResponse
    | LogSentResponse
    | LogResponse
)


class Response(RootModel):
    root: ResponseType = Field(discriminator="response")
