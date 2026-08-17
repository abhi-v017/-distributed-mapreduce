"""
Benchmarks the MapReduce framework at increasing worker counts and produces
the speedup graph + numbers for your resume.

Runs with --delay 0 (the artificial concurrency-demo sleep is OFF here) —
otherwise the fixed sleep would dominate the timing and mask the real
speedup from parallel processing.

Usage:
    python benchmark.py                     # defaults: 300k-line corpus, worker counts 1,2,4,8
    python benchmark.py --lines 1000000 --workers 1,2,4,8,16
"""

import argparse
import json
import os
import random
import shutil
import subprocess
import sys
import time

CORPUS_FILE = "benchmark_corpus.txt"
WORDS = ["the", "cat", "sat", "on", "mat", "dog", "ran", "fast", "and", "too",
         "search", "index", "distributed", "system", "coordinator", "worker",
         "task", "reduce", "map", "partition", "hash", "shard", "network"]


def generate_corpus(n_lines):
    if os.path.exists(CORPUS_FILE):
        print(f"[benchmark] {CORPUS_FILE} already exists, reusing it "
              f"(delete it manually to regenerate)")
        return
    print(f"[benchmark] generating {n_lines:,}-line corpus...")
    with open(CORPUS_FILE, "w") as f:
        for _ in range(n_lines):
            f.write(" ".join(random.choices(WORDS, k=15)) + "\n")
    size_mb = os.path.getsize(CORPUS_FILE) / 1_000_000
    print(f"[benchmark] done — {size_mb:.1f} MB")


def clean_run_dirs():
    for d in ["input", "intermediate", "output", "logs"]:
        shutil.rmtree(d, ignore_errors=True)


def run_once(n_workers, n_map, n_reduce):
    """Runs one full job with n_workers workers, returns wall-clock seconds."""
    clean_run_dirs()
    os.makedirs("logs", exist_ok=True)

    start = time.time()

    coord_log = open("logs/coordinator.log", "w")
    coord = subprocess.Popen(
        [sys.executable, "coordinator.py", CORPUS_FILE, str(n_map), str(n_reduce)],
        stdout=coord_log, stderr=subprocess.STDOUT,
    )
    time.sleep(1)  # let the coordinator start listening before workers connect

    workers = []
    for i in range(n_workers):
        w_log = open(f"logs/worker{i}.log", "w")
        w = subprocess.Popen(
            [sys.executable, "worker.py", "--job", "wordcount", "--delay", "0"],
            stdout=w_log, stderr=subprocess.STDOUT,
        )
        workers.append(w)

    coord.wait()
    for w in workers:
        w.wait()

    elapsed = time.time() - start
    return elapsed


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--lines", type=int, default=300_000, help="corpus size in lines")
    parser.add_argument("--workers", type=str, default="1,2,4,8", help="comma-separated worker counts to test")
    parser.add_argument("--n_map", type=int, default=16, help="map tasks — should be >= max worker count for even distribution")
    parser.add_argument("--n_reduce", type=int, default=4)
    args = parser.parse_args()

    worker_counts = [int(x) for x in args.workers.split(",")]
    generate_corpus(args.lines)

    results = {}
    for n in worker_counts:
        print(f"[benchmark] running with {n} worker(s)...")
        elapsed = run_once(n, args.n_map, args.n_reduce)
        results[n] = elapsed
        print(f"[benchmark]   -> {elapsed:.2f}s")

    baseline = results[worker_counts[0]]
    print("\n[benchmark] === RESULTS ===")
    print(f"{'workers':>8} {'time (s)':>10} {'speedup':>10}")
    for n in worker_counts:
        speedup = baseline / results[n]
        print(f"{n:>8} {results[n]:>10.2f} {speedup:>9.2f}x")

    with open("benchmark_results.json", "w") as f:
        json.dump({"corpus_lines": args.lines, "results": results}, f, indent=2)

    try:
        import matplotlib
        matplotlib.use("Agg")
        import matplotlib.pyplot as plt

        fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4.5))

        ax1.plot(worker_counts, [results[n] for n in worker_counts], marker="o")
        ax1.set_xlabel("number of workers")
        ax1.set_ylabel("wall-clock time (s)")
        ax1.set_title("Job time vs worker count")
        ax1.grid(alpha=0.3)

        speedups = [baseline / results[n] for n in worker_counts]
        ax2.plot(worker_counts, speedups, marker="o", label="actual speedup")
        ax2.plot(worker_counts, [n / worker_counts[0] for n in worker_counts],
                  linestyle="--", color="gray", label="ideal linear speedup")
        ax2.set_xlabel("number of workers")
        ax2.set_ylabel(f"speedup (relative to {worker_counts[0]} worker)")
        ax2.set_title("Speedup vs worker count")
        ax2.legend()
        ax2.grid(alpha=0.3)

        plt.tight_layout()
        plt.savefig("benchmark.png", dpi=150)
        print("\n[benchmark] chart saved to benchmark.png")
    except ImportError:
        print("\n[benchmark] matplotlib not installed — skipping chart. "
              "pip install matplotlib and rerun to generate benchmark.png")


if __name__ == "__main__":
    main()