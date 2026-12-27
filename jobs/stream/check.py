"""Helpers for scripts/day6.ps1 (run inside the airflow-scheduler container).

  python -m jobs.stream.check total
      rows the streaming job has saved so far (SUM(rows_in) of ops.stream_batches)
  python -m jobs.stream.check produce --max-events 12000 --events-per-sec 400
      sends live events, prints EXPECTED=<messages the processor must count>
  python -m jobs.stream.check wait --start <total before> --expected <n> --timeout 240
      waits until the processor has saved exactly n new rows; prints a summary;
      exit code 0 = PASS, 1 = FAIL
"""
import argparse
import sys
import time

from jobs.common import warehouse
from jobs.stream import producer


def total() -> int:
    with warehouse.connect() as conn:
        return int(conn.cursor().execute(
            "SELECT ISNULL(SUM(rows_in), 0) FROM ops.stream_batches").fetchone()[0])


def summary() -> None:
    with warehouse.connect() as conn:
        cur = conn.cursor()
        print("Last minutes in stream.event_metrics_minute:")
        for r in cur.execute("SELECT TOP 6 window_start, event_type, events, revenue_usd "
                             "FROM stream.event_metrics_minute ORDER BY window_start DESC, event_type").fetchall():
            print(f"  {r[0]}  {r[1]:9} events={r[2]:6}  revenue_usd={r[3]}")
        r = cur.execute("SELECT COUNT(*), SUM(rows_in), SUM(rows_rejected), AVG(avg_latency_sec), "
                        "MAX(avg_latency_sec) FROM ops.stream_batches "
                        "WHERE processed_at > DATEADD(minute, -15, SYSUTCDATETIME())").fetchone()
        print(f"Last 15 minutes: {r[0]} batches, {r[1]} rows, {r[2]} rejected, "
              f"avg latency {r[3]} s, worst batch {r[4]} s")
        print("Quarantine (stream) by reason:")
        for r in cur.execute("SELECT reject_reason, COUNT(*) FROM quarantine.stream_events_rejected "
                             "GROUP BY reject_reason ORDER BY 1").fetchall():
            print(f"  {r[0]:20} {r[1]}")


def main() -> int:
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("total")
    pr = sub.add_parser("produce")
    pr.add_argument("--day", default="2019-10-31")
    pr.add_argument("--events-per-sec", type=int, default=400)
    pr.add_argument("--max-events", type=int, default=12000)
    w = sub.add_parser("wait")
    w.add_argument("--start", type=int, required=True)
    w.add_argument("--expected", type=int, required=True)
    w.add_argument("--timeout", type=int, default=240)
    a = p.parse_args()

    if a.cmd == "total":
        print(f"TOTAL={total()}")
    elif a.cmd == "produce":
        r = producer.run(a.day, a.events_per_sec, a.max_events, bad_rate=0.002, dup_rate=0.002)
        # duplicates are dropped by the processor, so they are not counted in rows_in
        print(f"EXPECTED={r['sent'] - r['duplicate']}")
    else:
        deadline = time.time() + a.timeout
        got = total() - a.start
        while got < a.expected and time.time() < deadline:
            time.sleep(5)
            got = total() - a.start
            print(f"  processed {got} of {a.expected}")
        summary()
        if got == a.expected:
            print(f"RESULT=PASS processed exactly {got} new events (nothing lost, nothing counted twice)")
            return 0
        print(f"RESULT=FAIL processed {got}, expected {a.expected}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
