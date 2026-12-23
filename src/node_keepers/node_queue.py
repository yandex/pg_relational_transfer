from collections import deque
from collections.abc import Iterable

from src.data_structures.data_node import DataNode


class NodeQueue[T](deque[T]):
    def __str__(self):
        return ", ".join(map(str, self))


class TableNodeQueue:
    """
    Queue of data nodes grouped by table: one FIFO per table plus a FIFO of tables that have pending nodes.
    A batch takes up to `batch_size` nodes of the head table, wherever they were appended.
    """

    def __init__(self, nodes: Iterable[DataNode] = ()):
        self._queues: dict[str, deque[DataNode]] = {}
        self._tables: deque[str] = deque()
        self._size = 0
        for node in nodes:
            self.append(node)

    def append(self, node: DataNode) -> None:
        queue = self._queues.setdefault(node.table, deque())
        if not queue:
            self._tables.append(node.table)

        queue.append(node)
        self._size += 1

    def pop_batch(self, batch_size: int) -> list[DataNode]:
        if not self._tables:
            return []

        table = self._tables[0]
        queue = self._queues[table]
        batch = [queue.popleft() for _ in range(min(batch_size, len(queue)))]
        if not queue:
            self._tables.popleft()

        self._size -= len(batch)
        return batch

    def __len__(self) -> int:
        return self._size
