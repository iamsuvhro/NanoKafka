import threading
from nanokafka import NanoKafka

broker = NanoKafka()
broker.create_topic("events", num_partitions=2)


def producer():
    for i in range(10):
        broker.produce("events", f"msg-{i}", key=i)


def consumer():
    broker.join_group("events", "group1", "consumer1")
    while True:
        p, (offset, msg) = broker.poll("events", "group1", "consumer1")
        print(msg)
        broker.commit("events", "group1", p, offset)


t1 = threading.Thread(target=producer)
t2 = threading.Thread(target=consumer)

t1.start()
t2.start()
