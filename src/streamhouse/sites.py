"""Site master data: the source for the site dimension (dim_site).

In a real company this would come from an asset-management system. Here it is
built from the same fleet the simulator uses, so the numbers line up:
a site's capacity is the sum of its inverters' capacities.
"""

from __future__ import annotations

from datetime import date

from streamhouse.simulator import DEFAULT_SITES, build_fleet

# Descriptive facts about each site that the simulator does not need.
SITE_DETAILS = {
    "SITE-SG-01": ("Singapore", date(2022, 3, 15)),
    "SITE-AU-01": ("Brisbane, Australia", date(2021, 8, 1)),
    "SITE-IN-01": ("Rajasthan, India", date(2023, 1, 10)),
    "SITE-ES-01": ("Andalusia, Spain", date(2020, 5, 20)),
    "SITE-US-01": ("Arizona, USA", date(2022, 11, 5)),
}


def site_capacity_kw(devices_per_site: int = 4, seed: int = 42) -> dict[str, float]:
    """Total capacity per site = sum of its inverters' capacity_kw.

    Uses the same defaults as the simulator notebook, so it describes the same fleet.
    """
    totals: dict[str, float] = {}
    for device in build_fleet(DEFAULT_SITES, devices_per_site=devices_per_site, seed=seed):
        totals[device.site_id] = totals.get(device.site_id, 0.0) + device.capacity_kw
    return totals


def site_source_rows(devices_per_site: int = 4, seed: int = 42) -> list[dict]:
    """One row per site: what the source system says about each site today."""
    capacity = site_capacity_kw(devices_per_site, seed)
    rows = []
    for site in DEFAULT_SITES:
        location, commissioned = SITE_DETAILS[site.site_id]
        rows.append(
            {
                "site_id": site.site_id,
                "capacity_kw": capacity[site.site_id],
                "location": location,
                "commissioned_date": commissioned,
            }
        )
    return rows
