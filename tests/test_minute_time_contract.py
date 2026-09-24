"""Regression checks shared by quote refresh and minute confirmation."""
import json
from datetime import datetime

import pandas as pd
import pytest

from marketbase.intraday_collector import _to_ohlcv
from marketbase.intraday_collector import _audit_intraday_minutes
from marketbase.scheduled_pipeline import _refresh_candidate_prices
from strategies.full_market_t1 import build_minute_evidence


END = "interval_end_close_label"


def minute(stamp, price=10.0, **extra):
    return dict(code="600001", timestamp=stamp, close=price, open=price,
                high=price, low=price, volume=100, amount=price * 10000,
                volume_unit="hand", bar_label_semantics=END, **extra)


@pytest.mark.parametrize("decision", ["10:34:00", "10:34:06"])
def test_end_label_refresh_and_confirmation_agree(tmp_path, decision):
    frame = pd.DataFrame([minute("2026-09-23T10:33:00", 10),
                          minute("2026-09-23T10:34:00", 11),
                          minute("2026-09-23T10:35:00", 12)])
    now = datetime.fromisoformat(f"2026-09-23T{decision}+08:00")
    path = tmp_path / "candidates.json"
    path.write_text(json.dumps({"candidates": [{"code": "600001", "price": 9}]}))
    parquet = tmp_path / "minutes.parquet"
    frame.to_parquet(parquet)
    _refresh_candidate_prices(path, parquet, decision_at=now)
    assert json.loads(path.read_text())["candidates"][0]["price"] == 11
    assert build_minute_evidence(frame, "600001", now)["last_completed_minute"] == "10:34"


def test_confirmation_rejects_previous_date_and_uses_china_timezone():
    frame = pd.DataFrame([minute("2026-09-22T10:33:00", 99),
                          minute("2026-09-23T10:34:00", 11)])
    result = build_minute_evidence(frame, "600001", datetime.fromisoformat("2026-09-23T02:34:06+00:00"))
    assert result["last_completed_minute"] == "10:34"
    assert result["vwap"] == 11


def test_provisional_bar_does_not_become_final_just_by_waiting():
    frame = pd.DataFrame([minute("2026-09-23T10:35:00", fetched_at="2026-09-23T10:34:06+08:00")])
    result = build_minute_evidence(frame, "600001", datetime.fromisoformat("2026-09-23T10:36:06+08:00"))
    assert result["last_completed_minute"] is None


def test_collector_persists_label_semantics():
    source = pd.DataFrame([{"time": "10:33", "price": 10, "volume": 100, "amount": 100000},
                           {"time": "10:34", "price": 11, "volume": 200, "amount": 210000}])
    rows = _to_ohlcv(source, "2026-09-23")
    assert rows[0]["bar_label_semantics"] == END


def test_audit_0945_counts_only_elapsed_grid_not_whole_morning():
    labels = pd.date_range("2026-09-23T09:31:00", periods=15, freq="min")
    frame = pd.DataFrame([minute(t.isoformat()) for t in labels] + [minute("2026-09-23T09:46:00")])
    audit = _audit_intraday_minutes(frame, "2026-09-23", "09:30", 1, 1, 0, 0, [],
        observed_at=datetime.fromisoformat("2026-09-23T09:45:06+08:00"), session_phase="intraday")
    assert audit["expected_minutes"] == 15
    assert audit["actual_minutes"] == 15
    assert audit["mean_coverage_pct"] == 100


def test_audit_exact_time_matching_and_normal_lunch_break():
    from marketbase.intraday_collector import _generate_trading_minutes
    labels = _generate_trading_minutes("2026-09-23", "09:30", "15:00")
    frame = pd.DataFrame([minute(t.isoformat()) for t in labels])
    audit = _audit_intraday_minutes(frame, "2026-09-23", "09:30", 1, 1, 0, 0, [],
        observed_at=datetime.fromisoformat("2026-09-23T15:30:00+08:00"))
    assert audit["market_minute_coverage"]["10:00"] == 1
    assert audit["continuity_break_count"] == 0


def test_utc_label_display_is_china_time():
    frame = pd.DataFrame([minute("2026-09-23T02:34:00+00:00")])
    result = build_minute_evidence(frame, "600001", datetime.fromisoformat("2026-09-23T10:34:06+08:00"))
    assert result["last_completed_minute"] == "10:34"


@pytest.mark.parametrize("stamp", ["2026-09-23T12:00:00", "2026-09-23T15:01:00"])
def test_nontrading_end_labels_are_not_confirmation(stamp):
    result = build_minute_evidence(pd.DataFrame([minute(stamp)]), "600001",
        datetime.fromisoformat("2026-09-23T15:30:00+08:00"))
    assert result["last_completed_minute"] is None


def test_review_does_not_attribute_prepublication_interval_to_plan():
    from marketbase.plan_lifecycle import review_frozen_plans
    plan = {"code": "600001", "first_published_at": "2026-09-23T10:33:30+08:00",
            "buy_zone": {"low": 9.8, "high": 10.2}, "confirmation_price": 10.2,
            "no_chase_price": 11, "protection_price": 9}
    review = review_frozen_plans({"plans": [plan]}, {},
        pd.DataFrame([minute("2026-09-23T10:34:00")]),
        reviewed_at=datetime.fromisoformat("2026-09-23T10:35:00+08:00"))[0]
    assert review["review_status"] == "证据不足"


@pytest.mark.parametrize("row", [
    minute("2026-09-22T10:34:00"),
    minute("2026-09-23T10:35:00", fetched_at="2026-09-23T10:34:06+08:00"),
    {**minute("2026-09-23T10:34:00"), "bar_label_semantics": "unknown"},
])
def test_refresh_fails_closed_for_wrong_date_provisional_or_unknown(tmp_path, row):
    path = tmp_path / "candidates.json"
    path.write_text(json.dumps({"candidates": [{"code": "600001", "price": 9}]}))
    parquet = tmp_path / "minutes.parquet"
    pd.DataFrame([row]).to_parquet(parquet)
    result = _refresh_candidate_prices(path, parquet,
        decision_at=datetime.fromisoformat("2026-09-23T10:36:00+08:00"))
    assert result["updated_codes"] == []
    assert json.loads(path.read_text())["candidates"][0]["price"] == 9


@pytest.mark.parametrize("row", [minute("bad"), minute("2026-09-23T10:34:00", fetched_at="bad")])
def test_invalid_times_fail_closed_without_crashing(row):
    result = build_minute_evidence(pd.DataFrame([row]), "600001",
        datetime.fromisoformat("2026-09-23T10:36:00+08:00"))
    assert result["last_completed_minute"] is None
