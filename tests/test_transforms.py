import csv
import json
import pathlib

import pytest
from app import transforms as T
from app.policy import next_action
from conftest import offline

ROOT = pathlib.Path(__file__).resolve().parents[1]


# ---------------------------------------------------------------- time conversion
@pytest.mark.parametrize("raw,expected", [
    ("1:32.4", 92.4), ("1:32.400", 92.4), ("92.4", 92.4), (92.4, 92.4), (92, 92.0), ("0:59.999", 59.999),
    ("1:32,4", 92.4), ("1:02:03.5", 3723.5), ("-92.1", -92.1), ("0:00.000", 0.0),
])
def test_parse_time_ok(raw, expected):
    assert T.parse_time(raw) == pytest.approx(expected)


@pytest.mark.parametrize("raw", [None, "", "abc", "99:99.9", "nan", True, "1:2:3:4"])
def test_parse_time_invalid(raw):
    assert T.parse_time(raw) is None


def test_format_lap_time_roundtrip():
    assert T.format_lap_time(92.4) == "1:32.400"
    assert T.parse_time(T.format_lap_time(83.123)) == pytest.approx(83.123)


def test_utc_and_speed_units():
    assert T.parse_utc("2023-09-17T12:00:00").tzinfo is not None
    assert T.parse_utc("2023-09-17T14:00:00+02:00").hour == 12
    assert T.parse_utc("2023-09-17T12:00:00Z").hour == 12
    assert T.parse_utc("garbage") is None
    assert T.to_kmh(200, "mph") == pytest.approx(321.9, abs=0.1)
    assert T.to_kmh(80, "ms") == pytest.approx(288.0)
    assert T.to_kmh(310) == 310
    assert T.to_kmh(-5) is None and T.to_kmh(9999) is None


# ---------------------------------------------------------------- validate / clean / dedupe
def test_clean_laps_rejects_bad_rows_and_nulls_missing_sectors():
    rows = [
        {"session_key": 1, "driver_number": 1, "lap_number": 1, "lap_duration": 92.4, "duration_sector_1": None},
        {"session_key": 1, "driver_number": 1, "lap_number": 2, "lap_duration": None},          # missing
        {"session_key": 1, "driver_number": 1, "lap_number": 3, "lap_duration": -3},            # negative
        {"session_key": 1, "driver_number": 1, "lap_number": 4, "lap_duration": 0},             # zero
        {"session_key": 1, "driver_number": 1, "lap_number": 5, "lap_duration": 100000},        # absurd
        {"session_key": 1, "driver_number": 1, "lap_number": 6, "lap_duration": "x"},           # garbage
        {"session_key": 1, "lap_number": 7, "lap_duration": 90},                                # no driver
        "not a dict",
    ]
    res = T.clean_lap_rows(rows)
    assert len(res.valid) == 1 and res.valid[0]["sector1_s"] is None
    assert res.rejected == {"missing_lap_time": 1, "non_positive_lap_time": 2, "implausible_lap_time": 1,
                            "invalid_lap_time": 1, "missing_driver_number": 1, "not_an_object": 1}


def test_dedupe_last_wins():
    rows = [dict(session_key=1, driver_number=1, lap_number=1, lap_time_s=90.0),
            dict(session_key=1, driver_number=1, lap_number=1, lap_time_s=91.0),
            dict(session_key=1, driver_number=2, lap_number=1, lap_time_s=92.0)]
    out, n = T.dedupe_laps(rows)
    assert n == 1 and len(out) == 2 and out[0]["lap_time_s"] == 91.0


def test_sample_csv_is_cleaned_as_documented():
    with open(ROOT / "data" / "sample" / "sample_laps.csv", newline="") as fh:
        rows = list(csv.DictReader(fh))
    assert len(rows) == 32
    res = T.clean_lap_rows(rows)
    assert len(res.valid) == 25
    assert res.rejected == {"non_positive_lap_time": 2, "invalid_lap_time": 1, "missing_lap_time": 1,
                            "implausible_lap_time": 1, "duplicate": 2}
    by = {(r["driver_number"], r["lap_number"]): r for r in res.valid}
    assert by[(1, 1)]["lap_time_s"] == 92.4                              # "1:32.4" -> 92.4
    assert by[(1, 2)]["lap_time_s"] == 93.0                              # duplicate key, last one wins
    assert by[(16, 10)]["sector1_s"] is None and by[(16, 10)]["speed_trap_kmh"] is None
    assert by[(1, 1)]["speed_trap_kmh"] == pytest.approx(by[(1, 1)]["speed_trap_kmh"])  # mph converted, not None
    assert by[(1, 1)]["speed_trap_kmh"] > 250


def test_clean_pit_stint_driver_results():
    pits = T.clean_pit_rows([{"session_key": 1, "driver_number": 1, "lap_number": 20, "pit_duration": 22.1},
                             {"session_key": 1, "driver_number": 1, "lap_number": 20, "pit_duration": 22.5},
                             {"session_key": 1, "driver_number": 2, "lap_number": 21, "pit_duration": -1},
                             {"session_key": 1, "driver_number": 3, "lap_number": 22, "pit_duration": None}])
    assert [p["pit_duration_s"] for p in pits.valid] == [22.5, None]
    assert pits.rejected == {"implausible_pit_duration": 1, "duplicate": 1}
    st = T.clean_stint_rows([{"session_key": 1, "driver_number": 1, "stint_number": 1, "compound": "soft",
                              "lap_start": 1, "lap_end": 20, "tyre_age_at_start": 0},
                             {"session_key": 1, "driver_number": 1, "stint_number": 2, "lap_start": 9, "lap_end": 3}])
    assert st.valid[0]["compound"] == "SOFT" and st.rejected == {"lap_end_before_start": 1}
    d = T.clean_driver_rows([{"driver_number": 16, "name_acronym": "lec", "team_name": "Ferrari"}, {"driver_number": 5}])
    assert d.valid[0]["name_acronym"] == "LEC" and d.rejected_total == 1
    payload = json.loads(offline.OfflineRace().results_json())
    r = T.parse_jolpica_results(payload)
    assert len(r.valid) == 20 and r.valid[0]["position"] == 1
    with pytest.raises(ValueError):
        T.parse_jolpica_results({"nope": 1})


# ---------------------------------------------------------------- derived fields
def _lap(d, n, t, **kw):
    return {"session_key": 1, "driver_number": d, "lap_number": n, "lap_time_s": t, "position": None,
            "tyre_compound": None, "tyre_age": None, "is_pit_out_lap": False, **kw}


def test_derive_positions_gaps_fastest_tyres_and_pit_flags():
    laps = [_lap(1, 1, 90.0), _lap(1, 2, 90.0), _lap(1, 3, 95.0),
            _lap(2, 1, 91.0), _lap(2, 2, 89.0), _lap(2, 3, 90.0)]
    stints = [{"driver_number": 1, "compound": "SOFT", "lap_start": 1, "lap_end": 2, "tyre_age_at_start": 0},
              {"driver_number": 1, "compound": "HARD", "lap_start": 3, "lap_end": None, "tyre_age_at_start": 2}]
    pits = [{"session_key": 1, "driver_number": 1, "lap_number": 2}]
    out = {(l["driver_number"], l["lap_number"]): l for l in T.derive_session(laps, stints, pits)}
    assert out[(1, 1)]["position"] == 1 and out[(2, 1)]["position"] == 2 and out[(2, 1)]["gap_to_leader_s"] == 1.0
    assert out[(2, 2)]["position"] == 1                                      # 180 vs 180 -> tie => both P1
    assert out[(1, 3)]["position"] == 2 and out[(1, 3)]["gap_to_leader_s"] == 5.0
    assert out[(2, 2)]["is_fastest_lap"] and not out[(1, 1)]["is_fastest_lap"]
    assert out[(1, 3)]["delta_to_best_s"] == 5.0
    assert out[(1, 2)]["is_pit_lap"] and out[(1, 3)]["is_pit_out_lap"]
    assert out[(1, 1)]["tyre_compound"] == "SOFT" and out[(1, 3)]["tyre_compound"] == "HARD" and out[(1, 3)]["tyre_age"] == 2


def test_derive_skips_cumulative_position_when_laps_missing():
    laps = [_lap(1, 1, 90.0, position=4), _lap(1, 3, 90.0, position=4), _lap(2, 1, 91.0), _lap(2, 3, 91.0)]
    out = {(l["driver_number"], l["lap_number"]): l for l in T.derive_session(laps, [], [])}
    assert out[(1, 3)]["gap_to_leader_s"] is None and out[(1, 3)]["position"] == 4


def test_derive_is_idempotent():
    race = offline.OfflineRace(session_key=7)
    rows = []
    for d in race.driver_numbers():
        rows += T.clean_lap_rows(json.loads(race.laps_json(d, 1, 57))).valid
    for r in rows:
        r.update(position=None, is_pit_out_lap=r["is_pit_out_lap"])
    first = T.derive_session([dict(r) for r in rows], [], [])
    second = T.derive_session([dict(r) for r in first], [], [])
    key = lambda l: (l["driver_number"], l["lap_number"])
    assert sorted(first, key=key) == sorted(second, key=key)


# ---------------------------------------------------------------- pit stop effect
def _driver_laps(positions, times, first_lap=1):
    return {first_lap + i: {"position": p, "lap_time_s": t} for i, (p, t) in enumerate(zip(positions, times))}


def test_pit_effect_values():
    # stop on lap 5: P2 before (lap 4) -> P4 three laps after (lap 8)
    positions = [2, 2, 2, 2, 5, 5, 4, 4, 4]
    times = [93.5, 93.3, 93.4, 93.2, 115.0, 100.0, 92.6, 92.6, 92.6]
    laps = _driver_laps(positions, times)
    eff = T.pit_effect(laps, 5, {5})
    assert eff["position_before"] == 2 and eff["position_after"] == 4 and eff["positions_change"] == -2
    assert eff["avg_lap_before_s"] == pytest.approx((93.3 + 93.4 + 93.2) / 3, abs=1e-3)
    assert eff["avg_lap_after_s"] == pytest.approx(92.6)            # out lap (lap 6) excluded


def test_pit_effect_gain_and_incomplete_window():
    laps = _driver_laps([6, 6, 6, 6, 8, 7, 5, 4], [90] * 8)
    assert T.pit_effect(laps, 5, {5})["positions_change"] == 2       # P6 -> P4: gained 2
    assert T.pit_effect(laps, 6, {6}) is None                        # needs laps 7,8,9
    assert T.pit_effect(laps, 1, {1}) is None                        # no lap before


def test_compute_pit_effects_marks_incomplete_as_none_then_fills_in():
    pit = [{"session_key": 1, "driver_number": 1, "lap_number": 3}]
    laps = [_lap(1, n, 90.0 + n) | {"position": 3} for n in range(1, 6)]
    assert T.compute_pit_effects(laps, pit)[0]["positions_change"] is None      # lap 6 missing
    laps.append(_lap(1, 6, 91.0) | {"position": 2})
    assert T.compute_pit_effects(laps, pit)[0]["positions_change"] == 1


def test_full_synthetic_race_produces_pit_effects():
    race = offline.OfflineRace(session_key=9161)
    rows = []
    for d in race.driver_numbers():
        rows += T.clean_lap_rows(json.loads(race.laps_json(d, 1, 57))).valid
    pits = T.clean_pit_rows(json.loads(race.pit_json(1, None))).valid
    stints = T.clean_stint_rows(json.loads(race.stints_json())).valid
    derived = T.derive_session(rows, stints, pits)
    assert {l["position"] for l in derived if l["lap_number"] == 57} == set(range(1, 21))
    eff = T.compute_pit_effects(derived, pits)
    assert len(eff) == len(pits) and sum(e["positions_change"] is not None for e in eff) >= len(pits) - 6
    assert any(l["is_fastest_lap"] for l in derived)
    assert all(l["tyre_compound"] for l in derived)


# ---------------------------------------------------------------- retry policy
def test_retry_policy():
    assert [next_action(n) for n in (1, 2, 3, 4)] == ["retry", "retry", "dead_letter", "dead_letter"]
    assert next_action(1, max_retries=1) == "dead_letter"


# ---------------------------------------------------------------- OpenF1 /position
def test_clean_position_rows():
    res = T.clean_position_rows([
        {"session_key": 1, "driver_number": 1, "date": "2023-09-17T12:00:00+00:00", "position": 1},
        {"session_key": 1, "driver_number": 1, "date": "2023-09-17T12:00:00+00:00", "position": 2},   # same key
        {"session_key": 1, "driver_number": 2, "date": "2023-09-17T12:00:01Z", "position": 99},        # impossible
        {"session_key": 1, "driver_number": 3, "date": "garbage", "position": 3}])
    assert len(res.valid) == 1 and res.valid[0]["position"] == 2
    assert res.rejected == {"implausible_position": 1, "missing_key_field": 1, "duplicate": 1}


def test_derive_uses_api_position_at_lap_end_with_cumulative_fallback():
    from datetime import datetime, timedelta, timezone
    t0 = datetime(2023, 9, 17, 12, 0, tzinfo=timezone.utc)
    laps = [_lap(1, 1, 90.0, date_start=t0), _lap(1, 2, 90.0, date_start=t0 + timedelta(seconds=90)),
            _lap(2, 1, 91.0, date_start=t0), _lap(2, 2, 91.0)]          # driver 2 lap 2: no date -> fallback
    pos = [{"driver_number": 1, "date": t0 + timedelta(seconds=90), "position": 3},      # at end of lap 1
           {"driver_number": 1, "date": t0 + timedelta(seconds=179), "position": 5},     # before end of lap 2
           {"driver_number": 1, "date": t0 + timedelta(seconds=181), "position": 9}]     # after end of lap 2
    out = {(l["driver_number"], l["lap_number"]): l for l in T.derive_session(laps, [], [], pos)}
    assert out[(1, 1)]["position"] == 3 and out[(1, 2)]["position"] == 5     # latest value at or before lap end
    assert out[(2, 1)]["position"] == 2 and out[(2, 2)]["position"] == 2     # no API rows for driver 2 -> cumulative rank


def test_api_positions_of_synthetic_race_agree_with_cumulative_ranking():
    race = offline.OfflineRace(session_key=9161)
    rows = []
    for d in race.driver_numbers():
        rows += T.clean_lap_rows(json.loads(race.laps_json(d, 1, 57))).valid
    positions = T.clean_position_rows(json.loads(race.positions_json(None, None))).valid
    assert len(positions) == 20 * 57
    a = {(l["driver_number"], l["lap_number"]): l["position"] for l in T.derive_session([dict(r) for r in rows], [], [], positions)}
    b = {(l["driver_number"], l["lap_number"]): l["position"] for l in T.derive_session([dict(r) for r in rows], [], [])}
    assert a == b


def test_lap_time_format_one_decimal():
    assert T.format_lap_time(92.4, 1) == "1:32.4" and T.format_lap_time(92.4) == "1:32.400"


# ---------------------------------------------------------------- Abu Dhabi 2026 reconstructed backup CSV
def test_abu_dhabi_backup_csv():
    path = ROOT / "data" / "backup" / "abu_dhabi_gp_2026_reconstructed.csv"
    with open(path, newline="", encoding="utf-8") as fh:
        rows = list(csv.DictReader(fh))
    res = T.clean_lap_rows(rows)
    assert res.rejected == {"missing_lap_time": 1}                    # Lindblad: out on lap 1, no timed lap
    by = {}
    for r in res.valid:
        by.setdefault(r["driver_number"], []).append(r)
    total = lambda n: sum(r["lap_time_s"] for r in by[n])
    assert len(by[3]) == 58 and total(3) == pytest.approx(5256.635, abs=0.01)           # VER 1:27:36.635
    assert total(81) - total(3) == pytest.approx(1.672, abs=0.01)                      # PIA +1.672
    assert total(12) - total(3) == pytest.approx(2.315, abs=0.01)                      # ANT +2.315
    derived = T.derive_session([dict(r) for r in res.valid], [], [])
    final = sorted((l for l in derived if l["lap_number"] == 58), key=lambda l: l["position"])
    assert [l["driver_number"] for l in final[:5]] == [3, 81, 12, 63, 1]               # VER PIA ANT RUS NOR
    names = {d["driver_number"]: d["name_acronym"] for d in T.extract_driver_names(rows)}
    assert names[3] == "VER" and names[81] == "PIA" and len(names) == 22


# ---------------------------------------------------------------- rejected-row samples
def test_rejected_rows_keep_raw_samples():
    res = T.clean_lap_rows([
        {"session_key": 1, "driver_number": 3, "lap_number": 2, "lap_duration": -5},
        {"session_key": 1, "driver_number": 3, "lap_number": 3},
        {"session_key": 1, "driver_number": 3, "lap_number": 4, "lap_duration": "1:32.4"},
    ])
    assert res.rejected == {"non_positive_lap_time": 1, "missing_lap_time": 1}
    assert [s["reason"] for s in res.samples] == ["non_positive_lap_time", "missing_lap_time"]
    assert res.samples[0]["row"]["lap_duration"] == -5
    assert len(res.valid) == 1


def test_reject_samples_are_capped_but_counters_stay_exact():
    bad = [{"session_key": 1, "driver_number": 3, "lap_number": n} for n in range(1, 101)]   # no lap time
    res = T.clean_lap_rows(bad)
    assert res.rejected == {"missing_lap_time": 100}
    assert len(res.samples) == T.MAX_REJECT_SAMPLES


def test_jolpica_rejection_keeps_sample():
    res = T.parse_jolpica_results({"MRData": {"RaceTable": {"Races": [
        {"season": "2025", "round": "1", "Results": [{"position": "x", "Driver": {"code": "LEC"}}]}]}}})
    assert res.rejected == {"missing_key_field": 1}
    assert res.samples and res.samples[0]["row"]["position"] == "x"
