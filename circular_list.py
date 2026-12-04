
class CircularList:
    def __init__(self):
        self._head = None
        self._ptr = None

    def is_empty(self) -> bool:
        return self._head is None

    def insertAtPtr(self, value: str):
        if self._ptr is None:
            self._head = CLNode(value, None, None)
            self._head.next = self._head
            self._head.prev = self._head
            self._ptr = self._head
            return

        new_node = CLNode(value, self._ptr, self._ptr.next)
        self._ptr.next.prev = new_node
        self._ptr.next = new_node
        
    def insert_at_end(self, value: str) -> str:
        if self._head is None:
            self._head = CLNode(value, None, None)
            self._head.next = self._head
            self._head.prev = self._head
            self._ptr = self._head
            return ""

        # El último nodo es el anterior a head.
        previous_serv = self._head.prev.value

        # Insertar entre el último nodo y head.
        new_node = CLNode(
            value,
            self._head.prev,
            self._head
        )

        self._head.prev.next = new_node
        self._head.prev = new_node

        return previous_serv

    def deleteAtPtr(self):
        if self._head is None or self._ptr is None:
            return

        if self._ptr.next == self._ptr:
            self._head = None
            self._ptr = None
            return

        node = self._ptr

        node.prev.next = node.next
        node.next.prev = node.prev

        if node == self._head:
            self._head = node.next

        self._ptr = node.next

    def move_to_head(self):
        self._ptr = self._head

    def get_next(self) -> str:
        if self._head is None or self._ptr is None:
            return ""

        ret_value = self._ptr.value
        self._ptr = self._ptr.next
        return ret_value

    def to_list(self):
        """Devuelve los valores en orden sin modificar el puntero."""
        result = []

        if self._head is None:
            return result

        current = self._head

        while True:
            result.append(current.value)
            current = current.next

            if current == self._head:
                break

        return result

    def find(self, value: str):
        """Busca un nodo y devuelve su referencia."""
        if self._head is None:
            return None

        current = self._head

        while True:
            if current.value == value:
                return current

            current = current.next

            if current == self._head:
                break

        return None

    def remove(self, value: str):
        """Elimina un nodo por su valor."""
        node = self.find(value)

        if node is None:
            return False

        self._ptr = node
        self.deleteAtPtr()

        return True

    def print(self):
        print(self.to_list())


class CLNode:
    def __init__(self, value: str, prev: 'CLNode', next: 'CLNode'):
        self.next = next
        self.prev = prev
        self.value = value
