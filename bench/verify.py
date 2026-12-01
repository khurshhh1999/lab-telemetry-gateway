"""Check a benchmark run against what actually landed in ClickHouse."""

from __future__ import annotations

import json
import sys
import time

from labgw.sink import clickhouse_client


def _table(rows: list[tuple[str, object]]) -> None:
    width = max(len(k) for k, _ in rows)
    for key, value in rows:
        if isinstance(value, float):
            value = f"{value:,.1f}"
        elif isinstance(value, int):
            value = f"{value:,}"
        print(f"  {key:<{width}}  {value}")


def _delivery(ch, run: dict) -> tuple[int, int]:
    """Rows and distinct readings of this run that are on disk (the memory buffer is flushed first)."""
    lo, hi = run["seq_base"], run["seq_base"] + 10**9
    ch.command("OPTIMIZE TABLE lab.readings")
    rows, uniq = ch.query(
        "SELECT count(), uniqExact(device_id, seq) FROM lab.readings_disk "
        "WHERE seq >= %(lo)s AND seq < %(hi)s",
        {"lo": lo, "hi": hi},
    ).first_row
    return rows, uniq


def _latency(ch, start_ms: int, end_ms: int) -> tuple:
    return ch.query(
        """
        SELECT sum(length(lat_ms)), quantileExactArray(0.5)(lat_ms), quantileExactArray(0.95)(lat_ms),
               quantileExactArray(0.99)(lat_ms), quantileExactArray(0.999)(lat_ms), max(arrayMax(lat_ms))
        FROM lab.pipeline_latency
        WHERE ts >= fromUnixTimestamp64Milli(%(a)s) AND ts <= fromUnixTimestamp64Milli(%(b)s)
        """,
        {"a": start_ms, "b": end_ms},
    ).first_row


def throughput(run: dict) -> int:
    ch = clickhouse_client()
    rows, uniq = _settle(ch, run, timeout=30)
    lo, hi = run["seq_base"], run["seq_base"] + 10**9
    span_ms, worst_second = ch.query(
        """
        SELECT toUnixTimestamp64Milli(max(ingest_ts)) - toUnixTimestamp64Milli(min(ingest_ts)),
               (SELECT min(c) FROM (
                    SELECT toStartOfSecond(ingest_ts) s, count() c FROM lab.readings
                    WHERE seq >= %(lo)s AND seq < %(hi)s GROUP BY s ORDER BY s
                    LIMIT 1000000 OFFSET 2) WHERE s < fromUnixTimestamp64Milli(%(end)s - 2000))
        FROM lab.readings WHERE seq >= %(lo)s AND seq < %(hi)s
        """,
        {"lo": lo, "hi": hi, "end": run["end_ms"]},
    ).first_row
    # Skip the first seconds (consumer warm-up) and allow the tail to land.
    n, p50, p95, p99, p999, pmax = _latency(ch, run["start_ms"] + 3000, run["end_ms"] + 1000)
    print("\nThroughput run")
    _table(
        [
            ("target rate (records/s)", run["target_rate"]),
            ("duration (s)", run["duration_s"]),
            ("records sent", run["sent"]),
            ("acknowledged by gateway", run["acked"]),
            ("stored in ClickHouse (distinct)", uniq),
            ("lost", run["acked"] - uniq),
            ("achieved rate (records/s)", round(uniq / (span_ms / 1000))),
            ("slowest single second (records)", worst_second),
            ("latency samples", n),
            ("ingest -> stored p50 (ms)", p50),
            ("ingest -> stored p95 (ms)", p95),
            ("ingest -> stored p99 (ms)", p99),
            ("ingest -> stored p99.9 (ms)", p999),
            ("ingest -> stored max (ms)", pmax),
        ]
    )
    return 0 if uniq == run["acked"] else 1


def outage(run: dict, down_ms: int, up_ms: int) -> int:
    ch = clickhouse_client()
    # The sink has a backlog to work through once Kafka is back.
    rows, uniq = _settle(ch, run)
    time.sleep(3)  # let the last per-second gateway counters land
    spooled, replayed, buffering_s, peak = ch.query(
        """
        SELECT sum(spooled), sum(replayed), uniqExactIf(toStartOfSecond(ts), mode != 'direct'), max(b)
        FROM (SELECT ts, mode, spooled, replayed, sum(spool_bytes) OVER (PARTITION BY toStartOfSecond(ts)) b
              FROM lab.gateway_stats FINAL
              WHERE ts >= fromUnixTimestamp64Milli(%(a)s))
        """,
        {"a": run["start_ms"]},
    ).first_row
    caught_up_ms = ch.query(
        """
        SELECT toUnixTimestamp64Milli(max(stored_ts)) FROM lab.readings
        WHERE seq >= %(lo)s AND seq < %(hi)s AND ingest_ts <= fromUnixTimestamp64Milli(%(up)s)
        """,
        {"lo": run["seq_base"], "hi": run["seq_base"] + 10**9, "up": up_ms},
    ).first_row[0]
    during = ch.query(
        """
        SELECT uniqExact(device_id, seq) FROM lab.readings
        WHERE seq >= %(lo)s AND seq < %(hi)s
          AND ingest_ts BETWEEN fromUnixTimestamp64Milli(%(down)s) AND fromUnixTimestamp64Milli(%(up)s)
        """,
        {"lo": run["seq_base"], "hi": run["seq_base"] + 10**9, "down": down_ms, "up": up_ms},
    ).first_row[0]
    print("\nKafka outage run")
    _table(
        [
            ("rate (records/s)", run["target_rate"]),
            ("kafka down for (s)", round((up_ms - down_ms) / 1000)),
            ("records sent", run["sent"]),
            ("acknowledged by gateway", run["acked"]),
            ("rejected / failed at gateway", run["failed"]),
            ("accepted while kafka was down", during),
            ("written to disk spool", spooled),
            ("replayed from spool", replayed),
            ("peak spool size (MB)", peak / 1e6),
            ("seconds in buffering mode", buffering_s),
            ("backlog stored after kafka returned (s)", max(0.0, (caught_up_ms - up_ms) / 1000)),
            ("stored in ClickHouse (distinct)", uniq),
            ("duplicate rows before merge", rows - uniq),
            ("lost", run["acked"] - uniq),
        ]
    )
    return 0 if uniq == run["acked"] else 1


def _settle(ch, run: dict, timeout: float = 300) -> tuple[int, int]:
    """Wait for the sink to work through its backlog, then return (rows, distinct) on disk."""
    deadline = time.monotonic() + timeout
    rows, uniq = _delivery(ch, run)
    while uniq < run["acked"] and time.monotonic() < deadline:
        time.sleep(2)
        rows, uniq = _delivery(ch, run)
    return rows, uniq


def crash(run: dict) -> int:
    ch = clickhouse_client()
    rows, uniq = _settle(ch, run)
    print("\nClickHouse crash run")
    _table(
        [
            ("rate (records/s)", run["target_rate"]),
            ("records sent", run["sent"]),
            ("acknowledged by gateway", run["acked"]),
            ("stored in ClickHouse (distinct)", uniq),
            ("re-delivered rows before merge", rows - uniq),
            ("lost", run["acked"] - uniq),
        ]
    )
    return 0 if uniq == run["acked"] else 1


def traces(start_s: float, ticks: int) -> int:
    ch = clickhouse_client()
    a, b = int(start_s * 1000), int((start_s + ticks) * 1000)
    win = {"a": a, "b": b}

    def volume(table: str) -> tuple:
        traces_, spans = ch.query(f"SELECT uniqExact(trace_id), count() FROM lab.{table}").first_row
        disk, raw = ch.query(
            "SELECT sum(bytes_on_disk), sum(data_uncompressed_bytes) FROM system.parts "
            "WHERE active AND database = 'lab' AND table = %(t)s",
            {"t": table},
        ).first_row
        return traces_, spans, disk, raw

    full, kept = volume("spans_unsampled"), volume("spans")
    readings = ch.query(
        "SELECT uniqExact(device_id, seq) FROM lab.readings WHERE ts >= fromUnixTimestamp64Milli(%(a)s) "
        "AND ts < fromUnixTimestamp64Milli(%(b)s) AND seq < 1000000000",
        win,
    ).first_row[0]

    # A trace is "tied" to an injected fault if its reading falls inside the fault window
    # (plus 30 s, so the first report after a silent fault counts).
    tied_sql = """
        SELECT uniqExact(f.device_id, f.started) AS faults,
               uniqExactIf((f.device_id, f.started), s.trace_id != '') AS faults_with_trace,
               uniqExactIf(s.trace_id, s.trace_id != '') AS traces
        FROM (SELECT * FROM lab.injected_faults FINAL
              WHERE started >= fromUnixTimestamp64Milli(%(a)s)
                AND started < fromUnixTimestamp64Milli(%(b)s)) f
        LEFT JOIN (SELECT device_id, trace_id, toInt64(attrs['reading_ts_ms']) ts_ms
                   FROM lab.{table} WHERE name = 'gateway.ingest') s
          ON s.device_id = f.device_id
        WHERE s.trace_id = '' OR (s.ts_ms >= toUnixTimestamp64Milli(f.started)
                                  AND s.ts_ms <= toUnixTimestamp64Milli(f.ended) + 30000)
    """
    f_all = ch.query(tied_sql.format(table="spans_unsampled"), win).first_row
    f_kept = ch.query(tied_sql.format(table="spans"), win).first_row
    n_faults = ch.query(
        "SELECT count() FROM lab.injected_faults FINAL WHERE started >= fromUnixTimestamp64Milli(%(a)s) "
        "AND started < fromUnixTimestamp64Milli(%(b)s)",
        win,
    ).first_row[0]
    reasons = ch.query(
        "SELECT keep_reason, uniqExact(trace_id) FROM lab.spans GROUP BY 1 ORDER BY 2 DESC"
    ).result_rows

    def cut(i: int) -> str:
        return f"{100 * (1 - kept[i] / full[i]):.1f}%" if full[i] else "n/a"

    print("\nTrace sampling on a fixed traffic mix")
    _table(
        [
            ("readings in the mix", readings),
            ("injected faults", n_faults),
            ("traces: all / sampled", f"{full[0]:,} / {kept[0]:,}  (-{cut(0)})"),
            ("spans: all / sampled", f"{full[1]:,} / {kept[1]:,}  (-{cut(1)})"),
            ("bytes on disk: all / sampled", f"{full[2]:,} / {kept[2]:,}  (-{cut(2)})"),
            ("uncompressed bytes: all / sampled", f"{full[3]:,} / {kept[3]:,}  (-{cut(3)})"),
            ("faults with a trace in their window: all / sampled", f"{f_all[1]} / {f_kept[1]}"),
            ("fault-window traces: all / sampled", f"{f_all[2]:,} / {f_kept[2]:,}"),
            ("kept by reason", ", ".join(f"{r}={n:,}" for r, n in reasons)),
        ]
    )
    return 0


def main() -> int:
    mode = sys.argv[1]
    if mode == "throughput":
        return throughput(json.loads(sys.argv[2]))
    if mode == "outage":
        return outage(json.loads(sys.argv[2]), int(sys.argv[3]), int(sys.argv[4]))
    if mode == "crash":
        return crash(json.loads(sys.argv[2]))
    if mode == "traces":
        return traces(float(sys.argv[2]), int(sys.argv[3]))
    raise SystemExit(f"unknown mode {mode!r}")


if __name__ == "__main__":
    sys.exit(main())
