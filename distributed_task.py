"""并行计算，并从执行节点将结果写入共享 PFS。"""

import json
import os
import socket
import time
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import ray


@ray.remote(num_cpus=1)
def compute(task_id, run_dir, task_sleep):
    hostname = socket.gethostname()
    print(f"Task {task_id} running on {hostname}", flush=True)
    time.sleep(task_sleep)
    result = {
        "task_id": task_id,
        "hostname": hostname,
        "node_id": ray.get_runtime_context().get_node_id(),
        "pid": os.getpid(),
        "input": task_id,
        "output": task_id ** 2,
        "timestamp": datetime.now(timezone.utc).isoformat(),
    }
    path = Path(run_dir) / f"task_{task_id}.json"
    path.write_text(json.dumps(result, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")
    return result


def main():
    output_dir = Path(os.getenv("OUTPUT_DIR", "/mnt/pfs/output"))
    num_tasks = int(os.getenv("NUM_TASKS", "20"))
    task_sleep = float(os.getenv("TASK_SLEEP", "5"))
    if num_tasks < 1 or task_sleep < 0:
        raise ValueError("NUM_TASKS must be >= 1 and TASK_SLEEP must be >= 0")

    run_id = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_%f") + "_" + uuid4().hex[:8]
    run_dir = output_dir / run_id
    run_dir.mkdir(parents=True, exist_ok=False)
    ray.init(address="auto")
    try:
        print("Ray cluster resources:", ray.cluster_resources(), flush=True)
        futures = [
            compute.options(scheduling_strategy="SPREAD").remote(task_id, str(run_dir), task_sleep)
            for task_id in range(num_tasks)
        ]
        results = ray.get(futures)
        summary = {"run_id": run_id, "num_tasks": num_tasks, "results": results}
        (run_dir / "summary.json").write_text(
            json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
        )
        print(f"Saved {num_tasks} results to {run_dir}")
    finally:
        ray.shutdown()


if __name__ == "__main__":
    main()
