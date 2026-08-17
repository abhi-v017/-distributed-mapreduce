"""Same as worker.py but sleeps for a long time right after grabbing its
first MAP task, before ever calling ReportTaskDone. Used to simulate a
worker that's alive-but-hung (or about to be killed) so we can prove the
coordinator's timeout reassignment actually works."""

import time
import uuid
import grpc

import mapreduce_pb2
import mapreduce_pb2_grpc
from worker import run_map_task, run_reduce_task

worker_id = f"worker-FAULTY-{uuid.uuid4().hex[:4]}"
channel = grpc.insecure_channel("localhost:50051")
stub = mapreduce_pb2_grpc.CoordinatorStub(channel)
print(f"[{worker_id}] starting")

reply = stub.RequestTask(mapreduce_pb2.TaskRequest(worker_id=worker_id))
print(f"[{worker_id}] got task {reply.task_id}, now hanging forever (simulated crash)")
time.sleep(9999)  # never reports done — coordinator must time this out
