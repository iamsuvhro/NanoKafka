import threading
from collections import defaultdict


class ConsumerGroup:
    def __init__(self):
        self.members = set()
        self.assignment = defaultdict(list)
        self.lock = threading.Lock()

    def join(self, consumer_id, partitions):
        with self.lock:
            self.members.add(consumer_id)
            self._rebalance(partitions)

    def leave(self, consumer_id, partitions):
        with self.lock:
            self.members.discard(consumer_id)
            self._rebalance(partitions)

    def _rebalance(self, partitions):
        self.assignment.clear()
        if not self.members:
            return

        members = list(self.members)
        for i in range(len(partitions)):
            consumer = members[i % len(members)]
            self.assignment[consumer].append(i)

    def get_partitions(self, consumer_id):
        with self.lock:
            return list(self.assignment.get(consumer_id, []))
