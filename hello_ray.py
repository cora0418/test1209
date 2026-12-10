"""连接现有 Ray 集群并执行一个远程任务。"""

import socket
import ray


@ray.remote
def hello():
    return {"message": "Hello Ray!", "hostname": socket.gethostname()}


if __name__ == "__main__":
    ray.init(address="auto")
    try:
        print("Ray cluster resources:", ray.cluster_resources())
        print("Task result:", ray.get(hello.remote()))
    finally:
        ray.shutdown()
