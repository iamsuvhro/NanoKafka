import threading
from nanokafka.partition import Partition
from nanokafka.consumer_group import ConsumerGroup


class Topic:
    def __init__(self, name, num_partitions=1, **config):
        self.name = name
        self.partitions = [
            Partition(name, i, **config)
            for i in range(num_partitions)
        ]
        self.groups = {}
        self.lock = threading.Lock()

    def get_or_create_group(self, group_id):
        with self.lock:
            if group_id not in self.groups:
                self.groups[group_id] = ConsumerGroup()
            return self.groups[group_id]

    def produce(self, message, key=None):
        index = 0 if key is None else hash(key) % len(self.partitions)
        return self.partitions[index].append(message)

    def join_group(self, group_id, consumer_id):
        group = self.get_or_create_group(group_id)
        group.join(consumer_id, self.partitions)

    def leave_group(self, group_id, consumer_id):
        if group_id in self.groups:
            self.groups[group_id].leave(consumer_id, self.partitions)

    def poll(self, group_id, consumer_id):
        group = self.groups[group_id]
        partitions = group.get_partitions(consumer_id)

        for p_index in partitions:
            msg = self.partitions[p_index].poll(group_id)
            return p_index, msg

        return None

    def commit(self, group_id, partition_index, offset):
        self.partitions[partition_index].commit(group_id, offset)

    def lag(self, group_id):
        return {i: p.lag(group_id) for i, p in enumerate(self.partitions)}
