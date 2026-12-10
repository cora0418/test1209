"""验证 Ray Actor 在多次调用之间保持状态。"""

import os
import socket
import ray


@ray.remote(num_cpus=1)
class Counter:
    def __init__(self):
        self.count = 0
        self.hostname = socket.gethostname()

    def increment(self, value):
        self.count += value
        return {"hostname": self.hostname, "pid": os.getpid(), "count": self.count}

    def get_count(self):
        return self.count


if __name__ == "__main__":
    ray.init(address="auto")
    try:
        actors = [Counter.options(scheduling_strategy="SPREAD").remote() for _ in range(3)]
        print("First call:", ray.get([actor.increment.remote(1) for actor in actors]))
        print("Second call:", ray.get([actor.increment.remote(2) for actor in actors]))
        print("Final counts:", ray.get([actor.get_count.remote() for actor in actors]))
    finally:
        ray.shutdown()
