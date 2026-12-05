from google.protobuf import empty_pb2 as _empty_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class Notification(_message.Message):
    __slots__ = ("middle_ip",)
    MIDDLE_IP_FIELD_NUMBER: _ClassVar[int]
    middle_ip: str
    def __init__(self, middle_ip: _Optional[str] = ...) -> None: ...

class InfoResponse(_message.Message):
    __slots__ = ("used_blocks", "free_blocks")
    USED_BLOCKS_FIELD_NUMBER: _ClassVar[int]
    FREE_BLOCKS_FIELD_NUMBER: _ClassVar[int]
    used_blocks: int
    free_blocks: int
    def __init__(self, used_blocks: _Optional[int] = ..., free_blocks: _Optional[int] = ...) -> None: ...

class FileRequest(_message.Message):
    __slots__ = ("filename",)
    FILENAME_FIELD_NUMBER: _ClassVar[int]
    filename: str
    def __init__(self, filename: _Optional[str] = ...) -> None: ...

class ChunkMsg(_message.Message):
    __slots__ = ("min_block", "max_block")
    MIN_BLOCK_FIELD_NUMBER: _ClassVar[int]
    MAX_BLOCK_FIELD_NUMBER: _ClassVar[int]
    min_block: int
    max_block: int
    def __init__(self, min_block: _Optional[int] = ..., max_block: _Optional[int] = ...) -> None: ...

class OverwritingResponse(_message.Message):
    __slots__ = ("written_blocks", "real_free_blocks")
    WRITTEN_BLOCKS_FIELD_NUMBER: _ClassVar[int]
    REAL_FREE_BLOCKS_FIELD_NUMBER: _ClassVar[int]
    written_blocks: int
    real_free_blocks: int
    def __init__(self, written_blocks: _Optional[int] = ..., real_free_blocks: _Optional[int] = ...) -> None: ...

class FileInfoResponse(_message.Message):
    __slots__ = ("chunk_list", "remain_blocks")
    CHUNK_LIST_FIELD_NUMBER: _ClassVar[int]
    REMAIN_BLOCKS_FIELD_NUMBER: _ClassVar[int]
    chunk_list: _containers.RepeatedCompositeFieldContainer[ChunkMsg]
    remain_blocks: int
    def __init__(self, chunk_list: _Optional[_Iterable[_Union[ChunkMsg, _Mapping]]] = ..., remain_blocks: _Optional[int] = ...) -> None: ...

class DeleteRequest(_message.Message):
    __slots__ = ("filename", "blocks")
    FILENAME_FIELD_NUMBER: _ClassVar[int]
    BLOCKS_FIELD_NUMBER: _ClassVar[int]
    filename: str
    blocks: _containers.RepeatedScalarFieldContainer[int]
    def __init__(self, filename: _Optional[str] = ..., blocks: _Optional[_Iterable[int]] = ...) -> None: ...

class BlocksDeletionResponse(_message.Message):
    __slots__ = ("remain_blocks", "previous_free_blocks", "total_blocks")
    REMAIN_BLOCKS_FIELD_NUMBER: _ClassVar[int]
    PREVIOUS_FREE_BLOCKS_FIELD_NUMBER: _ClassVar[int]
    TOTAL_BLOCKS_FIELD_NUMBER: _ClassVar[int]
    remain_blocks: int
    previous_free_blocks: int
    total_blocks: int
    def __init__(self, remain_blocks: _Optional[int] = ..., previous_free_blocks: _Optional[int] = ..., total_blocks: _Optional[int] = ...) -> None: ...

class ReplicaRequest(_message.Message):
    __slots__ = ("ip",)
    IP_FIELD_NUMBER: _ClassVar[int]
    ip: str
    def __init__(self, ip: _Optional[str] = ...) -> None: ...

class ReplicationRequest(_message.Message):
    __slots__ = ("operation", "filename", "block_number", "data")
    OPERATION_FIELD_NUMBER: _ClassVar[int]
    FILENAME_FIELD_NUMBER: _ClassVar[int]
    BLOCK_NUMBER_FIELD_NUMBER: _ClassVar[int]
    DATA_FIELD_NUMBER: _ClassVar[int]
    operation: str
    filename: str
    block_number: int
    data: bytes
    def __init__(self, operation: _Optional[str] = ..., filename: _Optional[str] = ..., block_number: _Optional[int] = ..., data: _Optional[bytes] = ...) -> None: ...

class ReplicationResponse(_message.Message):
    __slots__ = ("success", "message")
    SUCCESS_FIELD_NUMBER: _ClassVar[int]
    MESSAGE_FIELD_NUMBER: _ClassVar[int]
    success: bool
    message: str
    def __init__(self, success: _Optional[bool] = ..., message: _Optional[str] = ...) -> None: ...

class ReviveFilesResponse(_message.Message):
    __slots__ = ("files",)
    FILES_FIELD_NUMBER: _ClassVar[int]
    files: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, files: _Optional[_Iterable[str]] = ...) -> None: ...

class ServerFileEntry(_message.Message):
    __slots__ = ("filename", "chunk_list")
    FILENAME_FIELD_NUMBER: _ClassVar[int]
    CHUNK_LIST_FIELD_NUMBER: _ClassVar[int]
    filename: str
    chunk_list: _containers.RepeatedCompositeFieldContainer[ChunkMsg]
    def __init__(self, filename: _Optional[str] = ..., chunk_list: _Optional[_Iterable[_Union[ChunkMsg, _Mapping]]] = ...) -> None: ...

class ServerFilesResponse(_message.Message):
    __slots__ = ("files",)
    FILES_FIELD_NUMBER: _ClassVar[int]
    files: _containers.RepeatedCompositeFieldContainer[ServerFileEntry]
    def __init__(self, files: _Optional[_Iterable[_Union[ServerFileEntry, _Mapping]]] = ...) -> None: ...
