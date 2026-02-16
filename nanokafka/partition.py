import threading
import json
import os
from collections import defaultdict


class Partition:
    def __init__(self, topic, index,
                 max_size=1000,
                 retention_size=5000,
                 backpressure="block",
                 data_dir="data"):

        self.topic = topic
        self.index = index

        self.log = []
        self.base_offset = 0
        self.next_offset = 0
        self.group_offsets = defaultdict(int)

        self.lock = threading.Lock()
        self.condition = threading.Condition(self.lock)

        self.max_size = max_size
        self.retention_size = retention_size
        self.backpressure = backpressure

        self.data_dir = data_dir
        os.makedirs(data_dir, exist_ok=True)

        self.log_file = f"{data_dir}/{topic}_{index}.log"
        self.offset_file = f"{data_dir}/{topic}_{index}.offsets"

        self._load_from_disk()

    # ---------------- Persistence ---------------- #

    def _load_from_disk(self):
        if os.path.exists(self.log_file):
            with open(self.log_file, "r") as f:
                for line in f:
                    offset, message = json.loads(line.strip())
                    self.log.append((offset, message))
                    self.next_offset = offset + 1

        if os.path.exists(self.offset_file):
            with open(self.offset_file, "r") as f:
                self.group_offsets = defaultdict(int, json.load(f))

        if self.log:
            self.base_offset = self.log[0][0]

    def _persist_log(self, offset, message):
        with open(self.log_file, "a") as f:
            f.write(json.dumps((offset, message)) + "\n")

    def _persist_offsets(self):
        with open(self.offset_file, "w") as f:
            json.dump(self.group_offsets, f)

    # ---------------- Produce ---------------- #

    def append(self, message):
        with self.condition:

            while len(self.log) >= self.max_size:
                if self.backpressure == "reject":
                    raise RuntimeError("Partition full")
                self.condition.wait()

            offset = self.next_offset
            self.log.append((offset, message))
            self.next_offset += 1

            self._persist_log(offset, message)
            self._apply_retention()

            self.condition.notify_all()
            return offset

    # ---------------- Consume ---------------- #

    def poll(self, group_id):
        with self.condition:

            if group_id not in self.group_offsets:
                self.group_offsets[group_id] = self.base_offset

            while True:
                committed = self.group_offsets[group_id]
                relative = committed - self.base_offset

                if relative < len(self.log):
                    return self.log[relative]

                self.condition.wait()

    def commit(self, group_id, offset):
        with self.condition:
            current = self.group_offsets.get(group_id, self.base_offset)
            if offset >= current:
                self.group_offsets[group_id] = offset + 1
                self._persist_offsets()
                self.condition.notify_all()

    # ---------------- Retention ---------------- #

    def _apply_retention(self):
        if len(self.log) <= self.retention_size:
            return

        if not self.group_offsets:
            return

        min_committed = min(self.group_offsets.values())
        delete_count = min_committed - self.base_offset

        if delete_count > 0:
            self.log = self.log[delete_count:]
            self.base_offset = min_committed

    # ---------------- Metrics ---------------- #

    def lag(self, group_id):
        with self.lock:
            committed = self.group_offsets.get(group_id, self.base_offset)
            return self.next_offset - committed
