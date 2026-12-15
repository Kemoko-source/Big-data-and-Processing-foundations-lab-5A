"""Summarise one Spark application from the history server's REST API (Spark 4.1.3 docs:
/docs/4.1.3/monitoring.html#rest-api): per job and stage, wall time, tasks, input, shuffle,
spill and the task-duration spread (skew check). Standard library only.

Usage: python stage_report.py <app-id> [history-url]   (default http://localhost:18080)
"""
import json
import sys
import urllib.request
from datetime import datetime


def get(base: str, path: str):
    with urllib.request.urlopen(f"{base}/api/v1/{path}") as r:
        return json.load(r)


def ts(s: str) -> datetime:
    return datetime.strptime(s.replace("GMT", ""), "%Y-%m-%dT%H:%M:%S.%f")


def mib(n: int) -> str:
    return f"{n / 2**20:,.0f}"


def main() -> None:
    app = sys.argv[1]
    base = sys.argv[2] if len(sys.argv) > 2 else "http://localhost:18080"
    a = get(base, f"applications/{app}")["attempts"][0]
    print(f"app {app}: {a['duration'] / 1000:,.1f} s, Spark {a['appSparkVersion']}")

    stages = {s["stageId"]: s for s in get(base, f"applications/{app}/stages?status=complete")}
    print("\njob  secs  stages  description")
    for j in sorted(get(base, f"applications/{app}/jobs"), key=lambda j: j["jobId"]):
        secs = (ts(j["completionTime"]) - ts(j["submissionTime"])).total_seconds() \
            if j.get("completionTime") else float("nan")
        print(f"{j['jobId']:>3} {secs:>6.1f}  {','.join(map(str, j['stageIds'])):<12} "
              f"{j['name'][:70]}")

    print("\nstage   secs tasks  input_MiB shufR_MiB shufW_MiB spillMem_MiB spillDisk_MiB "
          "task_s(min/med/max)  name")
    for sid in sorted(stages):
        s = stages[sid]
        if not s.get("completionTime"):
            continue
        secs = (ts(s["completionTime"]) - ts(s["submissionTime"])).total_seconds()
        q = get(base, f"applications/{app}/stages/{sid}/{s['attemptId']}/taskSummary"
                      "?quantiles=0,0.5,1")["executorRunTime"]
        print(f"{sid:>5} {secs:>6.1f} {s['numTasks']:>5} {mib(s['inputBytes']):>10} "
              f"{mib(s['shuffleReadBytes']):>9} {mib(s['shuffleWriteBytes']):>9} "
              f"{mib(s['memoryBytesSpilled']):>12} {mib(s['diskBytesSpilled']):>13} "
              f"{q[0] / 1000:>6.1f}/{q[1] / 1000:.1f}/{q[2] / 1000:.1f}  {s['name'][:40]}")


if __name__ == "__main__":
    main()
