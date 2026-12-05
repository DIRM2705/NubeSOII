from google.protobuf import empty_pb2 as _empty_pb2
from google.protobuf.internal import containers as _containers
from google.protobuf import descriptor as _descriptor
from google.protobuf import message as _message
from collections.abc import Iterable as _Iterable, Mapping as _Mapping
from typing import ClassVar as _ClassVar, Optional as _Optional, Union as _Union

DESCRIPTOR: _descriptor.FileDescriptor

class UploadRequest(_message.Message):
    __slots__ = ("nombre_archivo", "tam_archivo")
    NOMBRE_ARCHIVO_FIELD_NUMBER: _ClassVar[int]
    TAM_ARCHIVO_FIELD_NUMBER: _ClassVar[int]
    nombre_archivo: str
    tam_archivo: int
    def __init__(self, nombre_archivo: _Optional[str] = ..., tam_archivo: _Optional[int] = ...) -> None: ...

class FilenameRequest(_message.Message):
    __slots__ = ("nombre_archivo",)
    NOMBRE_ARCHIVO_FIELD_NUMBER: _ClassVar[int]
    nombre_archivo: str
    def __init__(self, nombre_archivo: _Optional[str] = ...) -> None: ...

class UploadResponse(_message.Message):
    __slots__ = ("nodes", "ack")
    NODES_FIELD_NUMBER: _ClassVar[int]
    ACK_FIELD_NUMBER: _ClassVar[int]
    nodes: _containers.RepeatedCompositeFieldContainer[NodeData]
    ack: int
    def __init__(self, nodes: _Optional[_Iterable[_Union[NodeData, _Mapping]]] = ..., ack: _Optional[int] = ...) -> None: ...

class NodeData(_message.Message):
    __slots__ = ("srv_addr", "min", "max")
    SRV_ADDR_FIELD_NUMBER: _ClassVar[int]
    MIN_FIELD_NUMBER: _ClassVar[int]
    MAX_FIELD_NUMBER: _ClassVar[int]
    srv_addr: str
    min: int
    max: int
    def __init__(self, srv_addr: _Optional[str] = ..., min: _Optional[int] = ..., max: _Optional[int] = ...) -> None: ...

class DownloadResponse(_message.Message):
    __slots__ = ("chunks", "ack")
    CHUNKS_FIELD_NUMBER: _ClassVar[int]
    ACK_FIELD_NUMBER: _ClassVar[int]
    chunks: _containers.RepeatedCompositeFieldContainer[NodeData]
    ack: int
    def __init__(self, chunks: _Optional[_Iterable[_Union[NodeData, _Mapping]]] = ..., ack: _Optional[int] = ...) -> None: ...

class ConfirmRequest(_message.Message):
    __slots__ = ("status", "filename", "srv_addr")
    STATUS_FIELD_NUMBER: _ClassVar[int]
    FILENAME_FIELD_NUMBER: _ClassVar[int]
    SRV_ADDR_FIELD_NUMBER: _ClassVar[int]
    status: bool
    filename: str
    srv_addr: _containers.RepeatedScalarFieldContainer[str]
    def __init__(self, status: _Optional[bool] = ..., filename: _Optional[str] = ..., srv_addr: _Optional[_Iterable[str]] = ...) -> None: ...

class ArchivoInfo(_message.Message):
    __slots__ = ("nombre_archivo", "bloques", "en_uso")
    NOMBRE_ARCHIVO_FIELD_NUMBER: _ClassVar[int]
    BLOQUES_FIELD_NUMBER: _ClassVar[int]
    EN_USO_FIELD_NUMBER: _ClassVar[int]
    nombre_archivo: str
    bloques: int
    en_uso: bool
    def __init__(self, nombre_archivo: _Optional[str] = ..., bloques: _Optional[int] = ..., en_uso: _Optional[bool] = ...) -> None: ...

class ListaArchivosResponse(_message.Message):
    __slots__ = ("archivos",)
    ARCHIVOS_FIELD_NUMBER: _ClassVar[int]
    archivos: _containers.RepeatedCompositeFieldContainer[ArchivoInfo]
    def __init__(self, archivos: _Optional[_Iterable[_Union[ArchivoInfo, _Mapping]]] = ...) -> None: ...
