"""
Worker — a dumb loop. It never talks to other workers, only the coordinator.

    while True:
        task = ask coordinator for work
        if MAP:    read shard, run user's map_fn, write partitioned intermediate files
        if REDUCE: read the relevant intermediate partition from every map task, run reduce_fn
        if WAIT:   sleep briefly, ask again
        if DONE:   exit
        report completion to coordinator
"""

import os
import sys
import time
import uuid
import hashlib
import argparse
import importlib
import grpc

import mapreduce_pb2
import mapreduce_pb2_grpc

INTERMEDIATE_DIR = "intermediate"
OUTPUT_DIR = "output"


def load_job(job_name):
    """Dynamically import app/{job_name}.py and grab its map_fn/reduce_fn.
    This is what makes the worker generic — it doesn't know at write-time
    which job it'll run, only at start-time via --job."""
    module = importlib.import_module(f"app.{job_name}")
    return module.map_fn, module.reduce_fn


def partition(key, n_reduce):
    # IMPORTANT: Python's built-in hash() is randomized per-process (a
    # security feature, PYTHONHASHSEED). Since map tasks run in different
    # worker processes, hash("the") would give a DIFFERENT partition number
    # in each process — the same key would be scattered across multiple
    # reduce buckets and double-counted. We need a hash that's stable
    # across processes, so we use md5 instead.
    digest = hashlib.md5(key.encode()).hexdigest()
    return int(digest, 16) % n_reduce


def run_map_task(task_id, input_file, n_reduce, map_fn, delay=5):
    time.sleep(delay)  # artificial delay so multiple workers have time to race for tasks. Set to 0 for real benchmarking — the delay would otherwise dominate and mask the actual speedup from parallelism.
    os.makedirs(INTERMEDIATE_DIR, exist_ok=True)
    with open(input_file) as f:
        contents = f.read()

    # One output bucket per reduce task, so a reducer only ever needs to
    # read files that end in its own partition number.
    buckets = {r: [] for r in range(n_reduce)}
    for key, value in map_fn(input_file, contents):
        buckets[partition(key, n_reduce)].append((key, value))

    for r, pairs in buckets.items():
        path = f"{INTERMEDIATE_DIR}/mr-{task_id}-{r}.txt"
        with open(path, "w") as out:
            for k, v in pairs:
                out.write(f"{k}\t{v}\n")


def run_reduce_task(task_id, n_map, reduce_fn):
    # Read partition `task_id` from every map task's output.
    grouped = {}
    for m in range(n_map):
        path = f"{INTERMEDIATE_DIR}/mr-{m}-{task_id}.txt"
        if not os.path.exists(path):
            continue  # that map task might have produced zero keys for this bucket
        with open(path) as f:
            for line in f:
                key, value = line.rstrip("\n").split("\t")
                grouped.setdefault(key, []).append(value)

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    out_path = f"{OUTPUT_DIR}/mr-out-{task_id}.txt"
    with open(out_path, "w") as out:
        for key in sorted(grouped):
            out.write(f"{key}\t{reduce_fn(key, grouped[key])}\n")


def main(port=50051):
    parser = argparse.ArgumentParser()
    parser.add_argument("--job", default="wordcount", help="which app/*.py job to run, e.g. wordcount or invertedindex")
    parser.add_argument("--delay", type=float, default=5, help="artificial seconds to sleep per map task (0 for real benchmarking)")
    args = parser.parse_args()
    map_fn, reduce_fn = load_job(args.job)

    worker_id = f"worker-{uuid.uuid4().hex[:8]}"
    channel = grpc.insecure_channel(f"localhost:{port}")
    stub = mapreduce_pb2_grpc.CoordinatorStub(channel)
    print(f"[{worker_id}] starting (job={args.job})")

    while True:
        reply = stub.RequestTask(mapreduce_pb2.TaskRequest(worker_id=worker_id))

        if reply.task_type == mapreduce_pb2.DONE:
            print(f"[{worker_id}] job done, exiting")
            break

        if reply.task_type == mapreduce_pb2.WAIT:
            time.sleep(1)
            continue

        if reply.task_type == mapreduce_pb2.MAP:
            print(f"[{worker_id}] running MAP task {reply.task_id}")
            run_map_task(reply.task_id, reply.input_file, reply.n_reduce, map_fn, args.delay)
            stub.ReportTaskDone(mapreduce_pb2.TaskDoneRequest(
                worker_id=worker_id, task_type=mapreduce_pb2.MAP, task_id=reply.task_id))

        elif reply.task_type == mapreduce_pb2.REDUCE:
            print(f"[{worker_id}] running REDUCE task {reply.task_id}")
            run_reduce_task(reply.task_id, reply.n_map, reduce_fn)
            stub.ReportTaskDone(mapreduce_pb2.TaskDoneRequest(
                worker_id=worker_id, task_type=mapreduce_pb2.REDUCE, task_id=reply.task_id))


if __name__ == "__main__":
    main()