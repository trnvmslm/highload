from google.protobuf.internal import containers as _containers
from google.protobuf.internal import enum_type_wrapper as _enum_type_wrapper
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from typing import ClassVar as _ClassVar, Iterable as _Iterable, Mapping as _Mapping, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class VoteStatus(int, metaclass=_enum_type_wrapper.EnumTypeWrapper):
    __slots__ = ()
    VOTE_STATUS_UNSPECIFIED: _ClassVar[VoteStatus]
    VOTE_STATUS_ACCEPTED: _ClassVar[VoteStatus]
    VOTE_STATUS_ALREADY_COUNTED: _ClassVar[VoteStatus]
VOTE_STATUS_UNSPECIFIED: VoteStatus
VOTE_STATUS_ACCEPTED: VoteStatus
VOTE_STATUS_ALREADY_COUNTED: VoteStatus

class CreatePollRequest(_message.Message):
    __slots__ = ("idempotency_key", "owner_id", "question", "options", "ends_at_epoch_ms")
    IDEMPOTENCY_KEY_FIELD_NUMBER: _ClassVar[int]
    OWNER_ID_FIELD_NUMBER: _ClassVar[int]
    QUESTION_FIELD_NUMBER: _ClassVar[int]
    OPTIONS_FIELD_NUMBER: _ClassVar[int]
    ENDS_AT_EPOCH_MS_FIELD_NUMBER: _ClassVar[int]
    idempotency_key: str
    owner_id: int
    question: str
    options: _containers.RepeatedScalarFieldContainer[str]
    ends_at_epoch_ms: int
    def __init__(self, idempotency_key: _Optional[str] = ..., owner_id: _Optional[int] = ..., question: _Optional[str] = ..., options: _Optional[_Iterable[str]] = ..., ends_at_epoch_ms: _Optional[int] = ...) -> None: ...

class CreatePollResponse(_message.Message):
    __slots__ = ("poll_id",)
    POLL_ID_FIELD_NUMBER: _ClassVar[int]
    poll_id: int
    def __init__(self, poll_id: _Optional[int] = ...) -> None: ...

class CastVoteRequest(_message.Message):
    __slots__ = ("poll_id", "user_id", "option_id")
    POLL_ID_FIELD_NUMBER: _ClassVar[int]
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    OPTION_ID_FIELD_NUMBER: _ClassVar[int]
    poll_id: int
    user_id: int
    option_id: int
    def __init__(self, poll_id: _Optional[int] = ..., user_id: _Optional[int] = ..., option_id: _Optional[int] = ...) -> None: ...

class CastVoteResponse(_message.Message):
    __slots__ = ("status",)
    STATUS_FIELD_NUMBER: _ClassVar[int]
    status: VoteStatus
    def __init__(self, status: _Optional[_Union[VoteStatus, str]] = ...) -> None: ...

class GetResultsRequest(_message.Message):
    __slots__ = ("poll_id",)
    POLL_ID_FIELD_NUMBER: _ClassVar[int]
    poll_id: int
    def __init__(self, poll_id: _Optional[int] = ...) -> None: ...

class OptionResult(_message.Message):
    __slots__ = ("option_id", "text", "votes", "percent")
    OPTION_ID_FIELD_NUMBER: _ClassVar[int]
    TEXT_FIELD_NUMBER: _ClassVar[int]
    VOTES_FIELD_NUMBER: _ClassVar[int]
    PERCENT_FIELD_NUMBER: _ClassVar[int]
    option_id: int
    text: str
    votes: int
    percent: float
    def __init__(self, option_id: _Optional[int] = ..., text: _Optional[str] = ..., votes: _Optional[int] = ..., percent: _Optional[float] = ...) -> None: ...

class GetResultsResponse(_message.Message):
    __slots__ = ("poll_id", "total_votes", "options", "counted_at_epoch_ms")
    POLL_ID_FIELD_NUMBER: _ClassVar[int]
    TOTAL_VOTES_FIELD_NUMBER: _ClassVar[int]
    OPTIONS_FIELD_NUMBER: _ClassVar[int]
    COUNTED_AT_EPOCH_MS_FIELD_NUMBER: _ClassVar[int]
    poll_id: int
    total_votes: int
    options: _containers.RepeatedCompositeFieldContainer[OptionResult]
    counted_at_epoch_ms: int
    def __init__(self, poll_id: _Optional[int] = ..., total_votes: _Optional[int] = ..., options: _Optional[_Iterable[_Union[OptionResult, _Mapping]]] = ..., counted_at_epoch_ms: _Optional[int] = ...) -> None: ...

class GetPollRequest(_message.Message):
    __slots__ = ("poll_id", "user_id")
    POLL_ID_FIELD_NUMBER: _ClassVar[int]
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    poll_id: int
    user_id: int
    def __init__(self, poll_id: _Optional[int] = ..., user_id: _Optional[int] = ...) -> None: ...

class GetPollResponse(_message.Message):
    __slots__ = ("poll_id", "owner_id", "question", "options", "ends_at_epoch_ms", "open", "my_option_id")
    POLL_ID_FIELD_NUMBER: _ClassVar[int]
    OWNER_ID_FIELD_NUMBER: _ClassVar[int]
    QUESTION_FIELD_NUMBER: _ClassVar[int]
    OPTIONS_FIELD_NUMBER: _ClassVar[int]
    ENDS_AT_EPOCH_MS_FIELD_NUMBER: _ClassVar[int]
    OPEN_FIELD_NUMBER: _ClassVar[int]
    MY_OPTION_ID_FIELD_NUMBER: _ClassVar[int]
    poll_id: int
    owner_id: int
    question: str
    options: _containers.RepeatedScalarFieldContainer[str]
    ends_at_epoch_ms: int
    open: bool
    my_option_id: int
    def __init__(self, poll_id: _Optional[int] = ..., owner_id: _Optional[int] = ..., question: _Optional[str] = ..., options: _Optional[_Iterable[str]] = ..., ends_at_epoch_ms: _Optional[int] = ..., open: bool = ..., my_option_id: _Optional[int] = ...) -> None: ...

class ClosePollRequest(_message.Message):
    __slots__ = ("poll_id", "user_id")
    POLL_ID_FIELD_NUMBER: _ClassVar[int]
    USER_ID_FIELD_NUMBER: _ClassVar[int]
    poll_id: int
    user_id: int
    def __init__(self, poll_id: _Optional[int] = ..., user_id: _Optional[int] = ...) -> None: ...

class ClosePollResponse(_message.Message):
    __slots__ = ("ends_at_epoch_ms",)
    ENDS_AT_EPOCH_MS_FIELD_NUMBER: _ClassVar[int]
    ends_at_epoch_ms: int
    def __init__(self, ends_at_epoch_ms: _Optional[int] = ...) -> None: ...
