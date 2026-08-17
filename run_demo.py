"""
Launches the coordinator and N workers automatically, all from one command.
Solves the "I switched terminals too slowly" problem entirely — no manual
racing needed. Logs from each process go to separate files so you can
inspect them afterward.

Usage:
    python run_demo.py sample.txt 4 3 3
    #                  input  n_map n_reduce n_workers
    python run_demo.py sample.txt 4 3 3 invertedindex
    #                  input  n_map n_reduce n_workers job_name
"""

import subprocess
import sys
import time
import os

def main():
    if len(sys.argv) < 5:
        print("usage: python run_demo.py <input_file> <n_map> <n_reduce> <n_workers> [job_name]")
        sys.exit(1)

    input_file, n_map, n_reduce, n_workers = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])
    job_name = sys.argv[5] if len(sys.argv) > 5 else "wordcount"
    os.makedirs("logs", exist_ok=True)

    print(f"[launcher] starting coordinator...")
    coord_log = open("logs/coordinator.log", "w")
    coord = subprocess.Popen(
        [sys.executable, "coordinator.py", input_file, n_map, n_reduce],
        stdout=coord_log, stderr=subprocess.STDOUT,
    )

    time.sleep(1)  # give the coordinator a moment to start listening

    workers = []
    for i in range(n_workers):
        print(f"[launcher] starting worker {i} (job={job_name})...")
        w_log = open(f"logs/worker{i}.log", "w")
        w = subprocess.Popen(
            [sys.executable, "worker.py", "--job", job_name],
            stdout=w_log, stderr=subprocess.STDOUT,
        )
        workers.append(w)
        time.sleep(0.3)  # small stagger so worker IDs print in a readable order

    print("[launcher] all processes started. Waiting for job to complete...")
    coord.wait()
    for w in workers:
        w.wait()

    print("[launcher] done. Check logs/coordinator.log and logs/worker*.log")
    print("[launcher] --- coordinator.log tail ---")
    with open("logs/coordinator.log") as f:
        print(f.read())


if __name__ == "__main__":
    main()