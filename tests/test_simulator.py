import json
from datetime import datetime, timedelta, timezone

from streamhouse.simulator import (
    VALID_RANGES,
    FaultConfig,
    FleetSimulator,
    batch_filename,
    build_fleet,
    is_out_of_range,
    solar_irradiance,
    write_batch,
)

EXPECTED_KEYS = {"device_id", "site_id", "event_time", "power_kw", "voltage_v", "temp_c", "irradiance"}
NOON_UTC = datetime(2026, 6, 1, 4, 0, tzinfo=timezone.utc)  # 12:00 in Singapore


def parse(ts: str) -> datetime:
    return datetime.fromisoformat(ts.replace("Z", "+00:00"))


def run(faults: FaultConfig, batches: int = 200, seed: int = 1):
    sim = FleetSimulator(fleet=build_fleet(), faults=faults, seed=seed)
    out = []
    for i in range(batches):
        now = NOON_UTC + timedelta(seconds=5 * i)
        readings, stats = sim.next_batch(now)
        out.append((now, readings, stats))
    return out


def test_schema_and_types():
    _, readings, _ = run(FaultConfig(), batches=1)[0]
    for r in readings:
        assert set(r) == EXPECTED_KEYS
        assert isinstance(r["device_id"], str) and isinstance(r["site_id"], str)
        assert r["device_id"].startswith(r["site_id"])
        parse(r["event_time"])  # valid ISO-8601
        for col in ("power_kw", "voltage_v", "temp_c", "irradiance"):
            assert isinstance(r[col], float)


def test_no_faults_means_clean_data():
    for now, readings, stats in run(FaultConfig(0, 0, 0), batches=50):
        assert stats.late == stats.duplicates == stats.out_of_range == 0
        assert len(readings) == 20  # 5 sites x 4 devices
        for r in readings:
            assert not is_out_of_range(r)
            assert now - parse(r["event_time"]) <= timedelta(seconds=2)


def test_late_readings_are_in_the_past():
    cfg = FaultConfig(late_rate=1.0, duplicate_rate=0, out_of_range_rate=0)
    now, readings, _ = run(cfg, batches=1)[0]
    for r in readings:
        age = now - parse(r["event_time"])
        assert age >= timedelta(minutes=cfg.late_min_minutes)
        assert age <= timedelta(minutes=cfg.late_max_minutes, seconds=3)


def test_out_of_range_readings_break_a_limit():
    cfg = FaultConfig(late_rate=0, duplicate_rate=0, out_of_range_rate=1.0)
    _, readings, _ = run(cfg, batches=1)[0]
    assert all(is_out_of_range(r) for r in readings)


def test_duplicates_are_resent_in_next_batch():
    cfg = FaultConfig(late_rate=0, duplicate_rate=1.0, out_of_range_rate=0)
    (_, first, _), (_, second, stats) = run(cfg, batches=2)
    assert stats.duplicates == len(first)
    for r in first:
        assert r in second  # exact same (device_id, event_time, values)


def test_fault_rates_are_roughly_as_configured():
    results = run(FaultConfig(), batches=500)  # ~10k readings
    fresh = sum(s.readings - s.duplicates for _, _, s in results)
    for attr in ("late", "out_of_range"):
        rate = sum(getattr(s, attr) for _, _, s in results) / fresh
        assert 0.04 < rate < 0.06, (attr, rate)
    dup_rate = sum(s.duplicates for _, _, s in results) / fresh
    assert 0.04 < dup_rate < 0.06


def test_seed_makes_runs_reproducible():
    a = [r for _, rs, _ in run(FaultConfig(), batches=5, seed=7) for r in rs]
    b = [r for _, rs, _ in run(FaultConfig(), batches=5, seed=7) for r in rs]
    assert a == b


def test_irradiance_is_zero_at_night_and_peaks_at_noon():
    assert solar_irradiance(3, 0) == 0
    assert solar_irradiance(12, 0) == max(solar_irradiance(h, 0) for h in range(24))
    assert VALID_RANGES["irradiance"][1] >= solar_irradiance(12, 0)


def test_write_batch_writes_json_lines(tmp_path):
    _, readings, _ = run(FaultConfig(), batches=1)[0]
    name = batch_filename(NOON_UTC, 3)
    path = write_batch(readings, str(tmp_path), name)

    assert name == "readings_20260601T040000_000003.json"
    lines = open(path, encoding="utf-8").read().splitlines()
    assert [json.loads(line) for line in lines] == readings
    assert [p.name for p in tmp_path.iterdir()] == [name]  # temp file is gone
