"""
Coordinator — the single process that owns all task state.

Task lifecycle (per task, map or reduce):
    IDLE -> IN_PROGRESS -> COMPLETED
              ^                |
              |________________|
              (timeout: assumed dead, reset to IDLE)

Phases: MAP -> REDUCE -> DONE. We never hand out reduce tasks until every
map task is COMPLETED, because any reduce task might depend on output from
any map task.
"""

import sys
import time
import threading
from concurrent import futures

import grpc
import mapreduce_pb2
import mapreduce_pb2_grpc

IDLE, IN_PROGRESS, COMPLETED = "IDLE", "IN_PROGRESS", "COMPLETED"
TASK_TIMEOUT_SECONDS = 10


class Task:
    def __init__(self, task_id, input_file=None):
        self.task_id = task_id
        self.input_file = input_file
        self.state = IDLE
        self.started_at = None
        self.assigned_to = None


class Coordinator(mapreduce_pb2_grpc.CoordinatorServicer):
    def __init__(self, input_files, n_reduce):
        self.n_map = len(input_files)
        self.n_reduce = n_reduce
        self.map_tasks = [Task(i, f) for i, f in enumerate(input_files)]
        self.reduce_tasks = [Task(i) for i in range(n_reduce)]
        self.phase = "MAP"
        self.lock = threading.Lock()
        print(f"[coordinator] {self.n_map} map tasks, {self.n_reduce} reduce tasks")

    # ---- internal helpers -------------------------------------------------

    def _reap_timed_out(self, tasks):
        """Any IN_PROGRESS task that's been running too long is assumed
        dead. Reset it to IDLE so it can be handed to a different worker.
        This is the entire fault-tolerance mechanism: no heartbeats needed."""
        now = time.time()
        for t in tasks:
            if t.state == IN_PROGRESS and now - t.started_at > TASK_TIMEOUT_SECONDS:
                print(f"[coordinator] task {t.task_id} timed out (was on {t.assigned_to}), reassigning")
                t.state = IDLE
                t.started_at = None
                t.assigned_to = None

    def _find_idle(self, tasks):
        for t in tasks:
            if t.state == IDLE:
                return t
        return None

    def _all_completed(self, tasks):
        return all(t.state == COMPLETED for t in tasks)

    # ---- RPC handlers -------------------------------------------------

    def RequestTask(self, request, context):
        with self.lock:
            if self.phase == "MAP":
                self._reap_timed_out(self.map_tasks)
                if self._all_completed(self.map_tasks):
                    print("[coordinator] all map tasks done -> switching to REDUCE phase")
                    self.phase = "REDUCE"
                else:
                    task = self._find_idle(self.map_tasks)
                    if task is None:
                        # Every remaining map task is IN_PROGRESS with someone
                        # else. Tell this worker to wait rather than spin fast.
                        return mapreduce_pb2.TaskReply(task_type=mapreduce_pb2.WAIT)
                    task.state = IN_PROGRESS
                    task.started_at = time.time()
                    task.assigned_to = request.worker_id
                    print(f"[coordinator] assigned MAP task {task.task_id} to {request.worker_id}")
                    return mapreduce_pb2.TaskReply(
                        task_type=mapreduce_pb2.MAP,
                        task_id=task.task_id,
                        input_file=task.input_file,
                        n_map=self.n_map,
                        n_reduce=self.n_reduce,
                    )

            if self.phase == "REDUCE":
                self._reap_timed_out(self.reduce_tasks)
                if self._all_completed(self.reduce_tasks):
                    self.phase = "DONE"
                else:
                    task = self._find_idle(self.reduce_tasks)
                    if task is None:
                        return mapreduce_pb2.TaskReply(task_type=mapreduce_pb2.WAIT)
                    task.state = IN_PROGRESS
                    task.started_at = time.time()
                    task.assigned_to = request.worker_id
                    print(f"[coordinator] assigned REDUCE task {task.task_id} to {request.worker_id}")
                    return mapreduce_pb2.TaskReply(
                        task_type=mapreduce_pb2.REDUCE,
                        task_id=task.task_id,
                        n_map=self.n_map,
                        n_reduce=self.n_reduce,
                    )

            return mapreduce_pb2.TaskReply(task_type=mapreduce_pb2.DONE)

    def ReportTaskDone(self, request, context):
        with self.lock:
            tasks = self.map_tasks if request.task_type == mapreduce_pb2.MAP else self.reduce_tasks
            task = tasks[request.task_id]
            if task.state == COMPLETED:
                # Duplicate report — this happens when a task was reassigned
                # for timing out, but the original "dead" worker was actually
                # just slow and finishes anyway. First completion wins; we
                # silently ignore the late one instead of double-counting.
                print(f"[coordinator] ignoring duplicate completion for task {request.task_id}")
            else:
                task.state = COMPLETED
                print(f"[coordinator] task {request.task_id} ({['MAP','REDUCE'][request.task_type]}) completed by {request.worker_id}")
            return mapreduce_pb2.TaskDoneReply(ack=True)

    def job_done(self):
        with self.lock:
            return self.phase == "DONE"


def split_input(path, n_map):
    """Naive split: read the file, chunk it into n_map roughly-equal pieces
    by line count, write each piece to input/shard-i.txt."""
    import os
    with open(path) as f:
        lines = f.readlines()
    os.makedirs("input", exist_ok=True)
    chunk = max(1, len(lines) // n_map)
    files = []
    for i in range(n_map):
        start, end = i * chunk, (i + 1) * chunk if i < n_map - 1 else len(lines)
        shard_path = f"input/shard-{i}.txt"
        with open(shard_path, "w") as out:
            out.writelines(lines[start:end])
        files.append(shard_path)
    return files


def serve(input_path, n_map, n_reduce, port=50051):
    input_files = split_input(input_path, n_map)
    coordinator = Coordinator(input_files, n_reduce)
    server = grpc.server(futures.ThreadPoolExecutor(max_workers=20))
    mapreduce_pb2_grpc.add_CoordinatorServicer_to_server(coordinator, server)
    server.add_insecure_port(f"[::]:{port}")
    server.start()
    print(f"[coordinator] listening on :{port}")

    try:
        while not coordinator.job_done():
            time.sleep(0.5)
        print("[coordinator] JOB COMPLETE")
        time.sleep(2)  # grace period so lingering workers get the DONE signal
    except KeyboardInterrupt:
        pass
    server.stop(0)


if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("usage: python coordinator.py <input_file> [n_map] [n_reduce]")
        sys.exit(1)
    input_path = sys.argv[1]
    n_map = int(sys.argv[2]) if len(sys.argv) > 2 else 4
    n_reduce = int(sys.argv[3]) if len(sys.argv) > 3 else 3
    serve(input_path, n_map, n_reduce)
