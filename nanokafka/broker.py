import threading
from nanokafka.topic import Topic


class NanoKafka:
    def __init__(self):
        self.topics = {}
        self.lock = threading.Lock()

    def create_topic(self, name, num_partitions=1,
                     max_size=1000,
                     retention_size=5000,
                     backpressure="block"):

        with self.lock:
            if name in self.topics:
                raise RuntimeError("Topic already exists")

            self.topics[name] = Topic(
                name,
                num_partitions=num_partitions,
                max_size=max_size,
                retention_size=retention_size,
                backpressure=backpressure
            )

    def produce(self, topic, message, key=None):
        return self.topics[topic].produce(message, key)

    def join_group(self, topic, group_id, consumer_id):
        self.topics[topic].join_group(group_id, consumer_id)

    def leave_group(self, topic, group_id, consumer_id):
        self.topics[topic].leave_group(group_id, consumer_id)

    def poll(self, topic, group_id, consumer_id):
        return self.topics[topic].poll(group_id, consumer_id)

    def commit(self, topic, group_id, partition_index, offset):
        self.topics[topic].commit(group_id, partition_index, offset)

    def lag(self, topic, group_id):
        return self.topics[topic].lag(group_id)
