# Distributed MapReduce — Complete Beginner's Guide

A from-scratch explanation of everything you need to understand before and while building this project. Read this once fully before writing code — it will save you from building blind.

---

## 1. What is MapReduce, actually?

MapReduce is a **programming model + system** for processing huge amounts of data by splitting the work across many machines (or processes) at once, instead of one machine doing everything sequentially.

It was invented at Google (2004 paper by Jeffrey Dean and Sanjay Ghemawat) to solve a real problem: they had to process web-scale data (billions of pages) and a single machine simply couldn't do it in reasonable time, or even fit the data in memory/disk.

The core idea is deceptively simple — **every big data problem can be broken into two steps:**

- **Map**: ansform it intake a piece of input, trto a list of `(key, value)` pairs.
- **Reduce**: take all values that share the same key, and combine them into a final result.

### The classic example: Word Count

Say you have 3 text files and want to count how many times every word appears across all of them.

**Map step** — for each file, for each word, emit `(word, 1)`:
```
File1: "the cat sat"      → (the,1) (cat,1) (sat,1)
File2: "the dog sat too"  → (the,1) (dog,1) (sat,1) (too,1)
File3: "cat and dog"      → (cat,1) (and,1) (dog,1)
```

**Shuffle step** (the system does this automatically) — group all values by key:
```
the: [1,1]
cat: [1,1]
sat: [1,1]
dog: [1,1]
too: [1]
and: [1]
```

**Reduce step** — for each key, sum the values:
```
the: 2
cat: 2
sat: 2
dog: 2
too: 1
and: 1
```

That's it. The magic isn't the logic (you could write this in 3 lines of Python for small data). The magic is: **what if the input is 10 terabytes spread across 1,000 files, and no single machine can hold it all or process it fast enough alone?** That's where the *system* part of MapReduce comes in — and that system is what you're building.

---

## 2. What you are actually building

You are **not** just writing a word-count script. You are building the **framework/system** that:

1. Splits a huge input into pieces
2. Hands those pieces out to multiple worker processes to run in parallel
3. Collects and organizes their intermediate output
4. Hands out the reduce work to workers
5. Combines everything into a final result
6. **Detects when a worker dies or hangs, and automatically reassigns its work to someone else** — without losing correctness or restarting the whole job

Point 6 is the part that makes this a genuine distributed systems project instead of a "multiprocessing tutorial." Anyone can parallelize word count with `multiprocessing.Pool`. Almost nobody builds the failure-recovery layer, which is the actual hard and interesting part of the original paper.

---

## 3. Key vocabulary (learn these before reading further)

| Term | Meaning |
|---|---|
| **Coordinator** (aka "Master") | The one central process that hands out work and tracks progress. Does not do any Map/Reduce work itself. |
| **Worker** | A process that asks the coordinator for work, does it, and reports back. You'll run many of these. |
| **Task** | One unit of work — either "map this input shard" or "reduce this group of keys." |
| **Shard / Split** | A chunk of the input file. If you split a 1GB file into 10 pieces, each piece is a shard. |
| **M** | Number of map tasks (usually = number of input shards) |
| **R** | Number of reduce tasks (you choose this — it determines how many output files you get) |
| **Intermediate file** | The output a map worker writes to disk, before reduce reads it. Not the final answer — a stepping stone. |
| **Partitioning** | Deciding *which* reduce task a given key's data should go to. Usually `hash(key) % R`. |
| **RPC (Remote Procedure Call)** | A way for one process (worker) to call a function that runs on another process (coordinator) over the network, as if it were a local function call. |
| **Heartbeat** | A periodic "I'm still alive" signal a worker could send the coordinator. (You can also just use timeouts instead — explained later.) |
| **Straggler** | A worker that's technically alive but running unusually slowly, dragging down the whole job. |
| **Idempotent** | An operation that gives the same result no matter how many times it's run. Important because a reassigned task might accidentally run twice. |

---

## 4. Why gRPC instead of raw sockets?

You *could* build this with raw TCP sockets, manually parsing bytes off the wire. That's what people did to learn networking in the 90s. It teaches you almost nothing about distributed systems — it just teaches you socket programming, which is a different skill.

**gRPC** lets you define your "API between coordinator and worker" as a contract (a `.proto` file), and it auto-generates all the networking, serialization, and function-call code for you in Python. This means:

- You write `coordinator.RequestTask(worker_id)` in your worker code, and it *feels* like a normal function call — but it's actually going over the network to another process.
- You get strong typing (no more "did I forget a field in this JSON dict" bugs).
- It's literally what real companies (including Google) use internally, so it's a legitimate, resume-relevant skill.

Think of the `.proto` file as a menu: it lists every "dish" (RPC method) the coordinator offers, and what ingredients (parameters) each one needs.

---

## 5. The full system, step by step

### Step 0 — Setup
The coordinator starts up. It's told: "here's the input file, split it into M pieces, and I want R reduce tasks." It creates a list of M map tasks, all marked `IDLE` (not started).

### Step 1 — Map phase
Each worker, when idle, calls the coordinator: **"give me work."**

- Coordinator finds an `IDLE` map task, marks it `IN_PROGRESS`, records the start time, and hands the shard's location to the worker.
- Worker reads that shard, runs the user-defined `Map()` function on it, and gets a list of `(key, value)` pairs.
- Worker doesn't just keep this in memory — it writes it to **R separate intermediate files** on local disk, one per reduce task, based on `partition = hash(key) % R`. This is how the system knows which reduce worker should eventually read which piece.
- Worker calls the coordinator: **"I finished task X, here's where the files are."**
- Coordinator marks that task `COMPLETED`.

This repeats until all M map tasks are `COMPLETED`.

### Step 2 — Reduce phase
Only starts once **all** map tasks are done (because any reduce task might need data from *any* map task).

- Idle workers ask for work again — now the coordinator hands out reduce tasks instead.
- A reduce worker for partition `p` reads the intermediate file numbered `p` from **every** map task (`mr-0-p`, `mr-1-p`, `mr-2-p`, ... `mr-M-p`), merges them, groups by key, and runs the user-defined `Reduce()` function on each key's full list of values.
- Output gets written to a final output file for that partition (e.g. `out-p`).
- Worker reports completion, coordinator marks it `COMPLETED`.

### Step 3 — Done
Once all R reduce tasks are `COMPLETED`, the job is finished. The R output files together are your final answer (e.g., for word count, each file has some words and their counts).

---

## 6. Fault tolerance — the heart of the project

This is the part that separates a "real" MapReduce clone from a toy. Here's the exact mental model:

**Problem:** what if a worker crashes, hangs, or gets killed while doing a task?

**Solution used by the real paper (and what you'll build):** the coordinator doesn't wait forever. Every time it assigns a task, it notes the timestamp. It periodically checks: *"has this task been `IN_PROGRESS` for more than N seconds?"* If yes, it assumes the worker is dead or stuck, and puts the task back to `IDLE` so any worker (including a new one) can pick it up again.

**Why timeouts instead of "heartbeats"?** Heartbeats (worker pings coordinator every second "I'm alive") work too, and are a valid alternative, but timeouts on task completion are simpler to implement correctly and are literally how the original MapReduce paper does it. You can mention both in an interview and explain the trade-off: heartbeats detect failure faster but add message overhead; timeouts are simpler but slower to detect failure.

**The tricky edge case (write a test for this):** what if the "dead" worker wasn't actually dead — just slow — and it finishes the task *after* the coordinator already reassigned it to someone else? Now you might have two workers both writing output for the same task. Your coordinator needs to make sure only the *first* completion for a given task counts, and ignore/discard late duplicate reports. This is a real race condition, and handling it correctly is a strong thing to describe in an interview.

**Why intermediate output is per-task, uniquely named (e.g. `mr-{mapTaskID}-{reduceTaskID}`):** this makes re-running a task safe (idempotent) — if task 3 gets redone, it just overwrites `mr-3-*` files, it doesn't corrupt anyone else's data.

---

## 7. Why local disk for intermediate files (not a shared database)?

In the real system, mappers run physically close to the data they're processing (this is called "data locality"), and write their output to their own local disk — not to some shared central storage. Reducers then reach out over the network and pull the specific files they need directly from each map worker.

For your simplified version, using a shared folder on your single machine is a reasonable simplification — but you should understand *why* real systems avoid a shared store here: a single shared storage system would become a massive bottleneck and single point of contention once you have hundreds of workers all trying to read/write it simultaneously. Knowing this distinction (and being able to explain it) is worth more in an interview than the code itself.

---

## 8. What "M" and "R" actually control

- **M (map tasks)** — determined by how many shards you split input into. More shards = more parallelism, but too many small shards adds overhead.
- **R (reduce tasks)** — you choose this upfront. It also determines your number of output files. Common real-world choice: R is often smaller than M (few hundred to few thousand), but for your project, something like R=3–5 is totally fine to reason about and demo.

---

## 9. Order you'll actually build things in (and why this order)

You cannot build this in a random order — each piece depends on the last actually working. This is why the day-by-day plan follows this sequence:

1. **Plumbing first** (coordinator and worker can talk at all, even if they do nothing useful yet) — because debugging networking issues *after* adding business logic is much harder than debugging them in isolation.
2. **Map phase, single worker** — prove the core logic works with zero concurrency complexity.
3. **Reduce phase, single worker** — same reasoning, still no concurrency.
4. **Multiple concurrent workers** — this is where real bugs appear (race conditions on task assignment), and it's much easier to find them once you already trust the single-worker logic.
5. **Fault tolerance** — added last, on top of a system you already know works, so if something breaks you know it's the fault-tolerance code, not some earlier bug.
6. **Second job type (inverted index)** — proves your framework is generic, not word-count-specific.
7. **Benchmarks + demo** — now that it works, measure it and package it for your resume/interview.

---

## 10. What "done" looks like

By the end, you should be able to:
- Run `python coordinator.py input/*.txt --M 8 --R 3`
- Run several `python worker.py` processes in separate terminals
- Watch them pull tasks, process data, and finish
- Kill one worker mid-job with `kill -9` and watch the job **still complete correctly**
- Point to the output files and confirm the word counts (or inverted index) are correct
- Show a graph of runtime vs number of workers (this is your "speedup" resume metric)

---

## 11. Common beginner confusions, addressed upfront

**"Isn't this just multiprocessing.Pool?"**
No — `Pool` runs functions in parallel on *one machine* with no concept of task failure, reassignment, or a coordinator/worker split. You're building the coordination *system*, not just parallel execution.

**"Why not just use real Hadoop/Spark?"**
Because the point of this project is to demonstrate you understand *how* those systems work internally — building a simplified version from scratch proves far more understanding than using an existing tool.

**"Do workers talk to each other directly?"**
No. In the classic model, workers only ever talk to the coordinator. (Some optimized real-world versions have reducers pull directly from mappers, but coordinator-mediated is the simpler and expected version for this project.)

**"What if two workers get assigned the same task?"**
Shouldn't happen if your coordinator's task-assignment logic uses a lock — but if you have a bug and it does happen, uniquely-named idempotent output files (per Section 6) prevent it from corrupting your results.

---

## 12. Compressed 4-day build plan (resume-ready, not the full 14-day version)

If you have 4 focused days instead of 2 weeks, here's the realistic compression. Each day strictly depends on the previous day working — do not start Day 2 until Day 1's single-worker map+reduce is actually producing correct output.

### Day 1 — proto, coordinator, single worker (biggest crunch day)
- Define `.proto`: `RequestTask`, `ReportTaskDone` RPCs
- Coordinator: splits input into M shards, tracks task list as `IDLE → IN_PROGRESS → COMPLETED`, no concurrency handling yet
- One worker: requests task, runs `Map()`, writes partitioned intermediate files; then requests reduce task, runs `Reduce()`, writes final output
- **Goal by end of day:** word count works correctly end-to-end with exactly one worker process
- **Protect this day:** don't touch fault tolerance or concurrency yet — get correctness first

### Day 2 — concurrent workers
- Spin up N worker processes simultaneously
- Add a `threading.Lock` (or similar) around the coordinator's task-assignment logic — this is where real race conditions surface for the first time
- **Goal by end of day:** N workers processing the same job in parallel, output still correct
- **Watch for:** two workers grabbing the same "idle" task before the first one's state update commits — this is the bug you're most likely to hit here

### Day 3 — fault tolerance (hardest thinking, not hardest typing)
- Coordinator checks: has any `IN_PROGRESS` task exceeded a timeout (e.g. 10s)? If yes, reset it to `IDLE`
- Kill-worker demo: `kill -9` a worker process mid-task, confirm the coordinator reassigns and the job still completes correctly
- Handle the late-straggler race: a "dead" worker that finishes anyway and reports late — coordinator must ignore duplicate completions for an already-reassigned task
- **Goal by end of day:** you can kill any worker at any point in the job and it still finishes correctly

### Day 4 — second job, benchmark, documentation
- Implement a second MapReduce job (inverted index: word → list of doc IDs) to prove your framework generalizes past word count
- Run on a real corpus (Wikipedia subset or Project Gutenberg dump), benchmark wall-clock time at 1, 2, 4, 8 workers, plot with matplotlib
- Write the README: architecture summary, how to run, the kill-demo recording/GIF, the benchmark graph
- **Goal by end of day:** a complete, demoable, documented repo

### Explicitly cut to protect these 4 days (mention these as deliberate scope decisions in your README — this is a strength in interviews, not a weakness)
- Coordinator crash recovery — the original MapReduce paper doesn't fully solve this either, it's fine to name it as a known limitation
- Straggler detection / speculative re-execution — nice-to-have, only attempt if Day 4 finishes early
- Custom binary intermediate file format — use newline-delimited JSON or CSV for intermediate files instead; save "design your own binary format" as a talking point for the search-engine project's inverted index instead

---

## 13. Reference: the mental model in one paragraph

*A coordinator holds a list of tasks (map tasks, then reduce tasks) and their states. Workers repeatedly ask "give me work," do it, and report back. The coordinator tracks how long each task has been running, and if a worker seems to have died, gives that task to someone else. Map workers write partitioned intermediate files to disk; reduce workers read the relevant partition from every map worker's output, merge, and produce final results. The whole system is really just a state machine (IDLE → IN_PROGRESS → COMPLETED) plus a timeout-based failure detector layered on top.*

Once this paragraph fully makes sense to you, you're ready to start building.
