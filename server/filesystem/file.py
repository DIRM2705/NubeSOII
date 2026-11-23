from enum import Enum
from dataclasses import dataclass
from struct import pack, unpack
from array import array

@dataclass
class TreeNode:
    _crc : int
    _file_id : int
    _first_byte : int
    _op_len : int
    _op_bytes : bytearray
    
    HEADER_SIZE = 20 #20 bytes usados para el encabezado, 4 para el crc, 8 para el id del archivo, 4 para el primer byte y 4 para la longitud
    
    def __init__(self, crc : int, file_id : int, first_byte : int, op_bytes : bytearray):
        self._crc = crc
        self._file_id = file_id
        self._first_byte = first_byte
        self._op_len = len(op_bytes)
        self._op_bytes = op_bytes
        
    @property
    def crc(self):
        return self._crc
    
    @property
    def file_id(self):
        return self._file_id
    
    @property
    def first_byte(self):
        return self._first_byte
    
    @property
    def op_len(self):
        return self._op_len
    
    @property
    def op_bytes(self):
        return self._op_bytes
        
    def merge(self, other : 'TreeNode'):
        """
        Une dos nodos para reflejar los cambios aplicados en el último cambio
        
        Params:
            - other : El nodo con el cambio a reflejar (almacena los bytes resultantes de la operación og xor cambio)
            
        Raises:
            - AssertionError sí los nodos son de archivos diferentes o son el mismo
        """
        assert self._file_id == other.file_id, "Los nodos deben pertenecer al mismo archivo"
        assert self._crc != other.crc, "Los nodos deben pertenecer a diferentes cambios"
        
        self_last = self.first_byte + self.op_len
        other_last = self.first_byte + other.op_len
        
        first_byte = min(self.first_byte, other.first_byte)
        last_byte = max(self_last, other_last)
        
        new_data = bytearray([0] * (last_byte-first_byte))
        
        for idx in range(len(new_data)):
            file_pos = idx + first_byte
            
            print(file_pos, idx)
            
            if (file_pos >= other.first_byte) and (file_pos <= other_last):
                new_data[idx] = other.op_bytes[idx + other.first_byte - first_byte]
            else:
                new_data[idx] = self.op_bytes[idx + self.first_byte - first_byte]
        
        crc = 0 #TODO: Calcular el crc
        return TreeNode(crc, self.file_id, self.first_byte, new_data)
    
    def tobytes(self) -> bytes:
        """
        Convierte a bytes el nodo del árbol en formato uint | uint | ulong | uint little-endian

        Returns:
            bytes: bytes que componen el objeto nodo
        """
        return pack(f"<IIQI", self._crc, self._file_id, self._first_byte, self._op_len) + self._op_bytes #Conveierte a uint|uint|ulong|uint formato little-endian 
    
    @staticmethod
    def frombytes(data : bytes) -> 'TreeNode':
        """
        Obtiene un nodo del árbol desde bytes

        Args:
            data (bytes): arreglo de bytes de al menos HEADER_SIZE de longitud

        Returns:
            TreeNode: Nodo del árbol generado a partir de los bytes
            
        Raises:
            AssertionException: Si los datos son más chicos que el tamaño del header
        """
        assert len(data) > TreeNode.HEADER_SIZE, f"Debe haber al menos {TreeNode.HEADER_SIZE + 1} bytes para obtener un nodo"
        
        crc, file_id, first_byte, op_len = unpack(f"<IIQI", data[:TreeNode.HEADER_SIZE]) #Obtiene datos uint|ulong|uint|uint en formato little-endian
        op_bytes = bytearray(data[TreeNode.HEADER_SIZE:TreeNode.HEADER_SIZE + op_len])
        return TreeNode(crc, file_id, first_byte, op_bytes)


if __name__ == "__main__":
    file = "Hola mundo".encode()
        
    #Simulando el guardado de un archivo
    node = TreeNode(5, 1, 0, file)
    
    bs = node.tobytes()
    
    print(bs)
    
    rebuild = TreeNode.frombytes(bs)
    
    assert rebuild.op_bytes.decode(), "Hola mundo"
    
    cambio = "Hoal".encode()
    
    node2 = TreeNode(6, 1, 0, cambio)
    
    bs = node.merge(node2).tobytes()
    
    print(bs)
    
    rebuild = TreeNode.frombytes(bs)
    
    print(rebuild.op_bytes.decode())
        
    