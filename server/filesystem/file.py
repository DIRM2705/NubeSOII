from enum import Enum
from dataclasses import dataclass

class Operation(Enum):
    Write = 0,
    Update = 1
    
@dataclass
class Header:
    _crc : int
    _operation : Operation
    _op_len : int
    _op_bytes : list[int]
    