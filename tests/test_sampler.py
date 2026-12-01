from labgw.sampler import Policy, TailSampler


def trace(i, device="ult-001", ts_s=None, status="ok", duration_us=800, **attrs):
    ts_s = i if ts_s is None else ts_s
    root = {
        "trace_id": f"{i:032x}",
        "span_id": f"{i:016x}",
        "device_id": device,
        "name": "gateway.ingest",
        "status": status,
        "start_us": ts_s * 1_000_000,
        "duration_us": duration_us,
        "attrs": {"reading_ts_ms": str(ts_s * 1000), "route": "kafka", **attrs},
    }
    return [root, {**root, "name": "gateway.route", "attrs": {}}]


def reasons(kept):
    return [r for r, _ in kept]


def test_policy_all_keeps_everything():
    s = TailSampler(Policy(mode="all"))
    assert all(reasons(s.offer(trace(i))) == ["all"] for i in range(50))
    assert s.traces_kept == 50


def test_healthy_traffic_is_sampled_at_roughly_the_baseline_ratio():
    s = TailSampler(Policy(baseline_ratio=0.25, lookback=0))
    for i in range(4000):
        s.offer(trace(i))
    assert 0.21 < s.traces_kept / s.traces_seen < 0.29
    assert set(s.reasons) == {"baseline"}


def test_baseline_decision_is_deterministic():
    a, b = TailSampler(), TailSampler()
    assert [bool(a.offer(trace(i))) for i in range(500)] == [bool(b.offer(trace(i))) for i in range(500)]


def test_anomalies_are_always_kept():
    s = TailSampler(Policy(baseline_ratio=0.0, lookback=0, context_s=0))
    assert reasons(s.offer(trace(1, fault="E21"))) == ["fault"]
    assert reasons(s.offer(trace(2, device="frz-001", excursion="1"))) == ["excursion"]
    assert reasons(s.offer(trace(3, device="ref-001", door_open="1"))) == ["door"]
    assert reasons(s.offer(trace(4, device="inc-001", status="error"))) == ["error"]
    assert reasons(s.offer(trace(5, device="inc-002", route="spool"))) == ["outage"]
    assert reasons(s.offer(trace(6, device="inc-003", duration_us=900_000))) == ["slow"]


def test_first_trace_after_a_reporting_gap_is_kept():
    s = TailSampler(Policy(baseline_ratio=0.0, lookback=0, context_s=0, gap_s=10))
    assert s.offer(trace(1, ts_s=100)) == []
    assert s.offer(trace(2, ts_s=101)) == []
    assert reasons(s.offer(trace(3, ts_s=160))) == ["gap"]


def test_lookback_and_context_surround_a_fault():
    s = TailSampler(Policy(baseline_ratio=0.0, lookback=3, context_s=5))
    for i in range(10):
        assert s.offer(trace(i)) == []
    kept = s.offer(trace(10, excursion="1"))
    assert reasons(kept) == ["lookback"] * 3 + ["excursion"]
    assert [spans[0]["trace_id"] for _, spans in kept] == [f"{i:032x}" for i in (7, 8, 9, 10)]
    # Recovery: healthy traces are kept for context_s after the last anomaly, then dropped again.
    assert reasons(s.offer(trace(11))) == ["context"]
    assert reasons(s.offer(trace(15))) == ["context"]
    assert s.offer(trace(16)) == []


def test_devices_are_tracked_independently():
    s = TailSampler(Policy(baseline_ratio=0.0, lookback=0, context_s=30))
    s.offer(trace(1, device="ult-001", fault="E21"))
    assert s.offer(trace(2, device="ult-002")) == []
    assert reasons(s.offer(trace(3, device="ult-001"))) == ["context"]
