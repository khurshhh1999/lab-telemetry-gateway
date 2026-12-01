import random

from labgw import config as C
from labgw.simulator import Device, Fault, Fleet, fleet_ids


def test_fleet_composition():
    ids = fleet_ids(200)
    assert len(ids) == len(set(ids)) == 200
    assert {i[:3] for i in ids} == set(C.KINDS)


def test_same_seed_same_traffic():
    def run(seed):
        fleet = Fleet(40, seed, fault_rate_per_hour=20)
        return [fleet.tick(1_000 + t, 1.0) for t in range(300)]

    assert run(3) == run(3)
    assert run(3) != run(4)


def test_healthy_devices_stay_in_range():
    fleet = Fleet(40, seed=1, fault_rate_per_hour=0)
    for t in range(1800):
        readings, faults = fleet.tick(t, 1.0)
        assert not faults and len(readings) == 40
        for r in readings:
            kind = C.kind_of(r["device_id"])
            assert kind.low <= r["temp_c"] <= kind.high, r


def test_compressor_failure_causes_excursion_and_fault_code():
    dev = Device("ult-001", random.Random(0))
    dev.fault = Fault("compressor_fail", 0, 600)
    readings = [dev.step(t, 1.0, 0)[0] for t in range(1, 300)]
    assert readings[5]["fault"] == "" and readings[30]["fault"] == "E21"
    assert readings[-1]["temp_c"] > C.KINDS["ult"].high


def test_sensor_dropout_is_silent_and_sequence_resumes():
    dev = Device("ref-001", random.Random(0))
    first, _ = dev.step(1, 1.0, 0)
    dev.fault = Fault("sensor_dropout", 1, 60)
    assert all(dev.step(t, 1.0, 0)[0] is None for t in range(2, 60))
    after, _ = dev.step(60, 1.0, 0)
    assert after["seq"] == first["seq"] + 1
