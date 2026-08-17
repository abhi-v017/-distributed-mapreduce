# Distributed MapReduce (Python + gRPC)

A from-scratch MapReduce framework: a coordinator hands out map/reduce tasks
to worker processes over gRPC, tracks task state, and reassigns tasks whose
worker times out (fault tolerance) — not just a `multiprocessing.Pool`
wrapper.

![fault tolerance demo](fault-tolerance-demo.gif)

*A worker grabs a task, then hangs (simulating a crash). After a 10-second
timeout, the coordinator reassigns the task to a healthy worker — the job
still completes correctly. [Full reproduction steps](#demo-fault-tolerance-kill-a-worker-mid-job).*

See `docs/mapreduce-project-guide.md` (from our chat) for the full
conceptual explanation and build plan this repo follows.

## Setup

```bash
pip install -r requirements.txt
# regenerate gRPC stubs if you ever edit mapreduce.proto:
python -m grpc_tools.protoc -I. --python_out=. --grpc_python_out=. mapreduce.proto
```

## Run word count

**Easiest: automated launcher (recommended — no manual terminal timing needed)**
```bash
python run_demo.py sample.txt 4 3 3
# args: input_file  n_map  n_reduce  n_workers
```
This starts the coordinator and N workers together automatically, waits for
the job to finish, and prints the coordinator's log so you can see multiple
worker IDs racing for tasks. Per-process logs are saved to `logs/`.

**Run the inverted-index job instead of word count:**
```bash
python run_demo.py sample.txt 4 3 3 invertedindex
```
Output goes to `output/mr-out-*.txt`, format: `word<TAB>doc1,doc2,doc3`. Proves
the framework is generic — same coordinator/worker code, different job
plugged in via `app/invertedindex.py` and the `--job` flag.

**Manual mode also supports `--job`:**
```bash
python worker.py --job invertedindex
```

Terminal 1:
```bash
python coordinator.py sample.txt 4 3
# args: input_file  n_map  n_reduce
```

Terminals 2, 3, 4 (as many workers as you want) — activate the venv in
*each* terminal **before** starting the coordinator, so you're not racing
against the job clock:
```bash
python worker.py
```

When the job finishes, results are in `output/mr-out-0.txt`, `mr-out-1.txt`, `mr-out-2.txt`
— one file per reduce partition, each line `word<TAB>count`.

## Benchmark: speedup vs worker count

```bash
pip install matplotlib
python benchmark.py
# optional: python benchmark.py --lines 1000000 --workers 1,2,4,8
```

Runs the same job at increasing worker counts (with the artificial demo
delay turned off) and times each run. Real results from a 300,000-line
(27MB) corpus:

| workers | time (s) | speedup |
|---------|----------|---------|
| 1       | 13.69    | 1.00x   |
| 2       | 9.13     | 1.50x   |
| 4       | 7.15     | 1.91x   |
| 8       | 6.62     | 2.07x   |

![benchmark](benchmark.png)

**Speedup is sublinear, and that's the honest, correct result** — not a bug.
Two real causes, worth being able to explain:
1. **Physical core count caps real parallelism.** Running 8 worker
   *processes* on a machine with fewer physical cores means some workers
   are time-sliced on the same core rather than genuinely running
   simultaneously. Check yours: `wmic cpu get NumberOfCores,NumberOfLogicalProcessors`.
2. **Fixed per-run overhead that doesn't shrink with more workers** —
   coordinator startup, the 1s wait before workers connect, gRPC
   round-trip latency per task request, and the reduce phase can't start
   until *every* map task is done (one straggler holds up the rest). None
   of this gets faster just by adding workers.

## Demo: fault tolerance (kill a worker mid-job)

![fault tolerance demo](fault-tolerance-demo.gif)

*A worker (`worker-FAULTY-5ffa`) grabs task 2, then hangs (simulating a
crash). After the 10-second timeout, the coordinator marks the task idle
again and reassigns it to a healthy worker — the job still completes
correctly.*

To reproduce this yourself:
1. Start the coordinator and 2-3 workers as above.
2. While a map task is in progress, find the worker's PID and `kill -9 <pid>`
   (or `Ctrl+C` it on Windows).
3. Watch the coordinator log — after `TASK_TIMEOUT_SECONDS` (10s, see
   `coordinator.py`), you'll see:
   ```
   [coordinator] task N timed out (was on worker-XXXX), reassigning
   [coordinator] assigned MAP task N to worker-YYYY
   ```
4. The job still completes correctly with all output present.

There's also `worker_faulty.py` — a worker that intentionally hangs forever
right after grabbing its first task, useful for a scripted/repeatable demo
instead of manually timing a `kill -9`.

## Project structure

```
mapreduce.proto         RPC contract (source of truth for coordinator<->worker)
mapreduce_pb2*.py        generated gRPC/protobuf code — don't hand-edit
coordinator.py           task state machine, timeout-based fault detection
worker.py                task execution loop, map/reduce runner, pluggable --job
worker_faulty.py         deliberately-hangs worker for testing reassignment
run_demo.py              launches coordinator + N workers automatically for testing
benchmark.py             times the job at increasing worker counts, plots speedup
app/wordcount.py         job 1: word frequency count
app/invertedindex.py     job 2: word -> list of documents containing it
requirements.txt
```

## Known, deliberate scope cuts (see docs for reasoning)

- No coordinator crash recovery (the original MapReduce paper doesn't fully
  solve this either — coordinator is a documented single point of failure)
- No speculative execution / straggler mitigation
- Intermediate files are plain tab-separated text, not a custom binary format

## Verified bug found + fixed during initial build

`hash()` in Python is randomized per-process by default (`PYTHONHASHSEED`).
Since map tasks run in separate worker processes, using `hash(key) % R` for
partitioning scattered the same key into different reduce buckets across
processes, causing duplicate/split keys in the output. Fixed by partitioning
on `md5(key)` instead, which is stable across processes. Worth mentioning in
an interview — it's a real distributed-systems correctness bug, not
something you'd hit in a single-process script.