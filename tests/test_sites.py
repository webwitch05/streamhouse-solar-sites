from streamhouse.simulator import DEFAULT_SITES, build_fleet
from streamhouse.sites import SITE_DETAILS, site_capacity_kw, site_source_rows


def test_every_simulator_site_has_details():
    assert {s.site_id for s in DEFAULT_SITES} == set(SITE_DETAILS)


def test_capacity_is_sum_of_inverters():
    fleet = build_fleet(DEFAULT_SITES, devices_per_site=4, seed=42)
    capacity = site_capacity_kw(devices_per_site=4, seed=42)
    for site_id, total in capacity.items():
        assert total == sum(d.capacity_kw for d in fleet if d.site_id == site_id)


def test_source_rows_shape():
    rows = site_source_rows()
    assert len(rows) == len(DEFAULT_SITES)
    for row in rows:
        assert set(row) == {"site_id", "capacity_kw", "location", "commissioned_date"}
        assert row["capacity_kw"] > 0
