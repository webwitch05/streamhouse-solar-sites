"""Solar-fleet sensor simulator.

Generates batches of sensor readings (one dict per reading) and writes them as
JSON-lines files into a landing folder. Some readings are deliberately faulty so
later pipeline steps have something to catch:

* late events       -> event_time pushed well into the past
* duplicates        -> the exact same reading emitted again in the *next* batch
* out-of-range      -> negative power, impossible voltage or temperature

Everything here is plain Python (no Spark), so it can be unit-tested locally and
imported from the Databricks notebook `notebooks/01_simulator.py`.
"""

from __future__ import annotations

import json
import math
import os
import random
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone

# ---------------------------------------------------------------------------
# Physical limits. A reading outside these is "out of range". Silver (step 4)
# should use the same numbers for its data-quality expectations.
# ---------------------------------------------------------------------------
VALID_RANGES = {
    "power_kw": (0.0, 150.0),  # no device is bigger than 150 kW; power is never negative
    "voltage_v": (180.0, 280.0),  # nominal 230 V AC
    "temp_c": (-40.0, 90.0),  # panel temperature
    "irradiance": (0.0, 1500.0),  # W/m^2 (clear-sky peak is ~1000-1100)
}

NOMINAL_VOLTAGE_V = 230.0


# ---------------------------------------------------------------------------
# Fleet description
# ---------------------------------------------------------------------------
@dataclass(frozen=True)
class Site:
    site_id: str
    utc_offset_hours: float  # used to work out local solar time (day / night)
    ambient_temp_c: float  # typical air temperature at the site


@dataclass(frozen=True)
class Device:
    device_id: str
    site_id: str
    capacity_kw: float  # inverter rating


# Sites spread across time zones so that some are in daylight whenever you run.
DEFAULT_SITES = [
    Site("SITE-SG-01", 8, 30.0),  # Singapore
    Site("SITE-AU-01", 10, 22.0),  # Brisbane
    Site("SITE-IN-01", 5.5, 32.0),  # Rajasthan
    Site("SITE-ES-01", 1, 18.0),  # Andalusia
    Site("SITE-US-01", -7, 25.0),  # Arizona
]


def build_fleet(
    sites: list[Site] | None = None,
    devices_per_site: int = 4,
    seed: int = 42,
) -> list[Device]:
    """Create `devices_per_site` inverters for each site, with a fixed random capacity."""
    rng = random.Random(seed)
    sites = sites or DEFAULT_SITES
    fleet = []
    for site in sites:
        for n in range(1, devices_per_site + 1):
            fleet.append(
                Device(
                    device_id=f"{site.site_id}-INV-{n:02d}",
                    site_id=site.site_id,
                    capacity_kw=rng.choice([50.0, 75.0, 100.0]),
                )
            )
    return fleet


# ---------------------------------------------------------------------------
# Fault configuration
# ---------------------------------------------------------------------------
@dataclass
class FaultConfig:
    late_rate: float = 0.05  # share of readings with an old event_time
    duplicate_rate: float = 0.05  # share of readings re-sent in the next batch
    out_of_range_rate: float = 0.05  # share of readings with an impossible value
    late_min_minutes: float = 10.0  # how late a late reading is (range)
    late_max_minutes: float = 60.0


# ---------------------------------------------------------------------------
# Healthy reading model
# ---------------------------------------------------------------------------
def solar_irradiance(local_hour: float, cloudiness: float) -> float:
    """Clear-sky bell curve between 06:00 and 18:00, scaled down by clouds (0..1)."""
    if local_hour <= 6 or local_hour >= 18:
        return 0.0
    clear_sky = 1000.0 * math.sin(math.pi * (local_hour - 6) / 12)
    return clear_sky * (1.0 - 0.7 * cloudiness)


def healthy_reading(device: Device, site: Site, event_time: datetime, rng: random.Random) -> dict:
    """One realistic, in-range reading for `device` at `event_time` (UTC)."""
    local = event_time + timedelta(hours=site.utc_offset_hours)
    local_hour = local.hour + local.minute / 60 + local.second / 3600

    irradiance = solar_irradiance(local_hour, cloudiness=rng.random() * 0.3)
    # Panels heat up in the sun: roughly +3 C per 100 W/m^2.
    temp_c = site.ambient_temp_c + 0.03 * irradiance + rng.gauss(0, 0.5)
    # Output scales with sunlight and drops ~0.4% per degree above 25 C.
    temp_derate = 1.0 - 0.004 * max(temp_c - 25.0, 0.0)
    power_kw = device.capacity_kw * (irradiance / 1000.0) * temp_derate * rng.uniform(0.92, 1.0)
    voltage_v = NOMINAL_VOLTAGE_V + rng.gauss(0, 3)

    return {
        "device_id": device.device_id,
        "site_id": device.site_id,
        "event_time": to_iso(event_time),
        "power_kw": round(max(power_kw, 0.0), 3),
        "voltage_v": round(voltage_v, 2),
        "temp_c": round(temp_c, 2),
        "irradiance": round(irradiance, 1),
    }


def to_iso(ts: datetime) -> str:
    """UTC ISO-8601 with milliseconds and a trailing Z, e.g. 2026-12-11T08:15:02.123Z."""
    return ts.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.") + f"{ts.microsecond // 1000:03d}Z"


# ---------------------------------------------------------------------------
# Fault injection (each takes a healthy reading and returns a faulty copy)
# ---------------------------------------------------------------------------
def make_late(reading: dict, event_time: datetime, cfg: FaultConfig, rng: random.Random) -> dict:
    minutes_late = rng.uniform(cfg.late_min_minutes, cfg.late_max_minutes)
    return {**reading, "event_time": to_iso(event_time - timedelta(minutes=minutes_late))}


def make_out_of_range(reading: dict, rng: random.Random) -> dict:
    """Break exactly one field so it is clearly outside VALID_RANGES."""
    kind = rng.choice(["negative_power", "voltage_low", "voltage_high", "temp_low", "temp_high"])
    bad = dict(reading)
    if kind == "negative_power":
        bad["power_kw"] = round(-rng.uniform(1, 50), 3)
    elif kind == "voltage_low":
        bad["voltage_v"] = round(rng.uniform(0, 50), 2)
    elif kind == "voltage_high":
        bad["voltage_v"] = round(rng.uniform(1000, 9999), 2)
    elif kind == "temp_low":
        bad["temp_c"] = round(rng.uniform(-273, -100), 2)
    else:
        bad["temp_c"] = round(rng.uniform(200, 999), 2)
    return bad


def is_out_of_range(reading: dict) -> bool:
    """True if any numeric field is outside VALID_RANGES."""
    return any(not (lo <= reading[col] <= hi) for col, (lo, hi) in VALID_RANGES.items())


# ---------------------------------------------------------------------------
# The simulator: produces one batch (= one landing file) at a time
# ---------------------------------------------------------------------------
@dataclass
class BatchStats:
    readings: int = 0
    late: int = 0
    duplicates: int = 0
    out_of_range: int = 0


@dataclass
class FleetSimulator:
    fleet: list[Device]
    sites: list[Site] = field(default_factory=lambda: list(DEFAULT_SITES))
    faults: FaultConfig = field(default_factory=FaultConfig)
    seed: int | None = None

    def __post_init__(self) -> None:
        self.rng = random.Random(self.seed)
        self._sites_by_id = {s.site_id: s for s in self.sites}
        # Readings chosen to be duplicated; they are re-sent in the next batch,
        # so the copies land in a *different file* from the originals.
        self._pending_duplicates: list[dict] = []

    def next_batch(self, now: datetime) -> tuple[list[dict], BatchStats]:
        """One reading per device at `now` (+/- small jitter), with faults injected."""
        stats = BatchStats()
        cfg = self.faults

        # Duplicates carried over from the previous batch go out first.
        batch = list(self._pending_duplicates)
        stats.duplicates = len(batch)
        self._pending_duplicates = []

        for device in self.fleet:
            event_time = now - timedelta(milliseconds=self.rng.randint(0, 2000))
            reading = healthy_reading(device, self._sites_by_id[device.site_id], event_time, self.rng)

            if self.rng.random() < cfg.late_rate:
                reading = make_late(reading, event_time, cfg, self.rng)
                stats.late += 1
            if self.rng.random() < cfg.out_of_range_rate:
                reading = make_out_of_range(reading, self.rng)
                stats.out_of_range += 1
            if self.rng.random() < cfg.duplicate_rate:
                self._pending_duplicates.append(dict(reading))

            batch.append(reading)

        # Shuffle so the file is not in neat device order (out-of-order arrival).
        self.rng.shuffle(batch)
        stats.readings = len(batch)
        return batch, stats


# ---------------------------------------------------------------------------
# Writing to the landing folder
# ---------------------------------------------------------------------------
def batch_filename(now: datetime, batch_no: int) -> str:
    return f"readings_{now.astimezone(timezone.utc):%Y%m%dT%H%M%S}_{batch_no:06d}.json"


def write_batch(readings: list[dict], landing_dir: str, filename: str) -> str:
    """Write readings as JSON lines (one object per line) and return the final path.

    The file is first written under a name starting with '.', which Spark and
    Auto Loader ignore, then renamed. So the stream never sees a half-written file.
    """
    os.makedirs(landing_dir, exist_ok=True)
    final_path = os.path.join(landing_dir, filename)
    tmp_path = os.path.join(landing_dir, f".{filename}.tmp")
    with open(tmp_path, "w", encoding="utf-8") as f:
        for r in readings:
            f.write(json.dumps(r) + "\n")
    os.replace(tmp_path, final_path)
    return final_path
