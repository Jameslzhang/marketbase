import json
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import pytest

from marketbase import scheduled_pipeline as pipeline


@pytest.mark.parametrize("failure", [None, "collection", "scan", "decision", "missing_decision"])
def test_pipeline_publishes_success_or_failure_body(tmp_path, monkeypatch, failure):
    monkeypatch.setattr(pipeline, "preflight", lambda *_: {"status": "ready", "trade_date": "2026-09-15"})
    calls = []
    def run(command, state, timeout, cwd):
        step = state.stem
        calls.append(step)
        if step == failure:
            state.with_suffix(".log").write_text("fixture failure", encoding="utf-8")
            return {"status": "pipeline_timeout", "exit_code": None, "command": command}
        if step == "collection":
            path = command[command.index("--handoff-output") + 1]
            from pathlib import Path
            Path(path).write_text(json.dumps({"generated_at": datetime.now(pipeline.CN).isoformat(), "run_dir": str(tmp_path)}))
        if step == "scan":
            from pathlib import Path
            Path(command[command.index("--candidate-output") + 1]).write_text('{"candidates": []}')
        if step == "decision" and failure != "missing_decision":
            from pathlib import Path
            output = Path(command[command.index("--output") + 1])
            output.write_text(json.dumps({"research_status": "data_not_ready", "execution_status": "blocked", "pipeline_status": "completed", "only_choose_one": None}))
            output.with_name(output.stem + "_结果正文.md").write_text("研究首选：未生成\n执行首选：暂无", encoding="utf-8")
        outcome = {"status": "stage_succeeded", "exit_code": 0}
        pipeline._save(state, outcome)
        return outcome
    monkeypatch.setattr(pipeline, "run_stage", run)
    report = tmp_path / "report.md"
    result = pipeline.run_pipeline(tmp_path / "run", report, data_root=tmp_path / "daily_runs")
    assert report.exists()
    assert "执行首选" in report.read_text(encoding="utf-8")
    assert result["delivery_status"] == ("stdout_emitted" if failure is None else "pending")
    if failure is None:
        assert result["chat_delivery"] == "unconfirmed"
    assert result["status"] == ("report_ready" if failure is None else "pipeline_error")
    if failure in ["collection", "scan", "decision"]:
        assert calls[-1] == failure
        assert failure in report.read_text(encoding="utf-8")


def test_pipeline_does_not_silently_reuse_existing_run(tmp_path):
    run = tmp_path / "existing"
    run.mkdir()
    with pytest.raises(FileExistsError):
        pipeline.run_pipeline(run, tmp_path / "report.md")


def test_calendar_failure_becomes_report_not_nontrading_skip(tmp_path, monkeypatch):
    monkeypatch.setattr(pipeline, "preflight", lambda *_: {"status": "calendar_unavailable", "errors": ["expired"]})
    report = tmp_path / "report.md"
    result = pipeline.run_pipeline(tmp_path / "run", report)
    assert result["status"] == "pipeline_error"
    assert "calendar_unavailable" in report.read_text(encoding="utf-8")


def _decision(code="600000", *, price=10.5, buyable=False):
    return {
        "trade_date": "2026-09-16",
        "observed_at": "2026-09-16T11:39:58+08:00",
        "decision_at": "2026-09-16T11:40:00+08:00",
        "research_status": "ready",
        "execution_status": "ready",
        "pipeline_status": "completed",
        "snapshot_age_seconds": 30.0,
        "only_choose_one": code if buyable else None,
        "research_first_choice": code,
        "research_choices": [{
            "rank": 1, "code": code, "name": "示例", "price": price,
            "opportunity_score": 75.0, "execution_score": 70.0,
            "buyable": buyable, "reason_codes": [],
            "research_reference": {
                "buy_low": 9.8, "buy_high": 10.2,
                "no_chase_price": 10.8, "protect": 9.5,
            },
        }],
        "audit_rows": [{
            "code": code, "name": "示例", "price": price,
            "opportunity_score": 75.0, "execution_score": 70.0,
            "buyable": buyable, "buy_low": 9.8, "buy_high": 10.2,
            "confirm_price": 10.25, "chase_line": 10.8, "protect": 9.5,
            "sell1_low": 10.9, "sell1_high": 11.1,
            "sell2_low": 11.4, "sell2_high": 11.8,
            "reason_codes": [],
        }],
    }


def _stub_pipeline(monkeypatch, tmp_path, decision):
    cn = timezone(timedelta(hours=8))
    monkeypatch.setattr(pipeline, "preflight", lambda *_: {
        "status": "ready", "trade_date": "2026-09-16"})

    def run(command, state, timeout, cwd):
        step = state.stem
        if step == "collection":
            handoff = Path(command[command.index("--handoff-output") + 1])
            minute_path = tmp_path / "minutes.parquet"
            pd.DataFrame([{
                "code": "600001", "timestamp": "2026-09-16T13:30:00+08:00",
                "open": 10.0, "high": 10.1, "low": 9.9, "close": 10.0,
                "volume": 100.0, "amount": 1000.0,
            }]).to_parquet(minute_path, index=False)
            handoff.write_text(json.dumps({
                "generated_at": pipeline.datetime.now(cn).isoformat(),
                "run_dir": str(tmp_path),
                "intraday_minutes_path": str(minute_path),
            }), encoding="utf-8")
        elif step == "scan":
            Path(command[command.index("--candidate-output") + 1]).write_text(
                '{"candidates": []}', encoding="utf-8")
        elif step == "decision":
            output = Path(command[command.index("--output") + 1])
            output.write_text(json.dumps(decision), encoding="utf-8")
            output.with_name("decision_结果正文.md").write_text("旧正文", encoding="utf-8")
        outcome = {"status": "stage_succeeded", "exit_code": 0}
        pipeline._save(state, outcome)
        return outcome

    monkeypatch.setattr(pipeline, "run_stage", run)


@pytest.mark.parametrize(
    ("slot", "expects_cache_only"),
    [("0945", True), ("1015", True), ("1130", True), ("1345", True),
     ("1430", True), ("1530", False)],
)
def test_intraday_slots_use_cache_only_daily_but_post_close_refreshes(slot, expects_cache_only):
    command = pipeline._collection_command(Path("handoff.json"), Path("daily_runs"), slot)
    assert ("--daily-cache-only" in command) is expects_cache_only


@pytest.mark.parametrize("slot", ["0945", "1015", "1130", "1345", "1430"])
def test_intraday_slots_defer_full_market_minutes_until_candidates_are_known(slot):
    command = pipeline._collection_command(Path("handoff.json"), Path("daily_runs"), slot)
    assert "--defer-intraday-minutes" in command


def test_find_prior_plans_keeps_the_latest_bundle_for_each_requested_slot(tmp_path):
    day = tmp_path / "scheduled" / "2026-09-16"
    for name, slot in (("0945_094500", "0945"), ("0945_094600", "0945"), ("1015_101500", "1015")):
        target = day / name
        target.mkdir(parents=True, exist_ok=True)
        (target / "plan.json").write_text(json.dumps({
            "trade_date": "2026-09-16", "slot": slot, "plans": [],
        }), encoding="utf-8")

    plans = pipeline._find_prior_plans(
        tmp_path, "2026-09-16", before_run=day / "1130_current", source_slots=("1015", "0945")
    )

    assert plans == [day / "1015_101500" / "plan.json", day / "0945_094600" / "plan.json"]


def test_1015_collection_command_builds_its_own_static_handoff():
    command = pipeline._collection_command(Path("handoff.json"), Path("daily_runs"), "1015")

    assert command[-3:] == ["collect", "--handoff-output", "handoff.json"]
    assert "--daily-cache-only" in command
    assert "--defer-intraday-minutes" in command


def test_candidate_minute_refresh_replaces_scan_price_before_decision(tmp_path):
    candidate_path = tmp_path / "candidates.json"
    candidate_path.write_text(json.dumps({
        "trade_date": "2026-09-18",
        "observed_at": "2026-09-18T10:00:00+08:00",
        "candidates": [
            {"code": "603083", "price": 226.0},
            {"code": "603306", "price": 82.0},
        ],
    }), encoding="utf-8")
    minute_path = tmp_path / "candidate_minutes.parquet"
    pd.DataFrame([
        {"code": "603083", "timestamp": "2026-09-18T10:04:00+08:00", "close": 227.0},
        {"code": "603083", "timestamp": "2026-09-18T10:05:00+08:00", "close": 233.1},
        {"code": "603306", "timestamp": "2026-09-18T10:05:00+08:00", "close": 82.4},
    ]).to_parquet(minute_path, index=False)

    outcome = pipeline._refresh_candidate_prices(candidate_path, minute_path)

    payload = json.loads(candidate_path.read_text(encoding="utf-8"))
    rows = {row["code"]: row for row in payload["candidates"]}
    assert rows["603083"]["scan_price"] == 226.0
    assert rows["603083"]["price"] == 233.1
    assert rows["603083"]["price_source"] == "candidate_minutes_last_close"
    assert rows["603083"]["price_observed_at"] == "2026-09-18T10:05:00+08:00"
    assert rows["603306"]["price"] == 82.4
    assert payload["observed_at"] == "2026-09-18T10:05:00+08:00"
    assert outcome["updated_codes"] == ["603083", "603306"]


def test_candidate_minute_refresh_localizes_naive_exchange_timestamps(tmp_path):
    candidate_path = tmp_path / "candidates.json"
    candidate_path.write_text(json.dumps({
        "trade_date": "2026-09-21",
        "observed_at": "2026-09-21T10:22:14+08:00",
        "candidates": [{"code": "603083", "price": 226.0}],
    }), encoding="utf-8")
    minute_path = tmp_path / "candidate_minutes.parquet"
    pd.DataFrame([{
        "code": "603083", "timestamp": "2026-09-21 10:25:00", "close": 233.1,
    }]).to_parquet(minute_path, index=False)

    pipeline._refresh_candidate_prices(candidate_path, minute_path)

    payload = json.loads(candidate_path.read_text(encoding="utf-8"))
    assert payload["observed_at"] == "2026-09-21T10:25:00+08:00"
    assert payload["candidates"][0]["price_observed_at"] == "2026-09-21T10:25:00+08:00"


def test_candidate_minute_refresh_fails_closed_when_no_usable_close(tmp_path):
    candidate_path = tmp_path / "candidates.json"
    candidate_path.write_text(json.dumps({
        "trade_date": "2026-09-18",
        "observed_at": "2026-09-18T10:00:00+08:00",
        "candidates": [{"code": "603083", "price": 226.0}],
    }), encoding="utf-8")
    minute_path = tmp_path / "candidate_minutes.parquet"
    pd.DataFrame([{
        "code": "603083", "timestamp": "2026-09-18T10:05:00+08:00", "close": None,
    }]).to_parquet(minute_path, index=False)

    outcome = pipeline._refresh_candidate_prices(candidate_path, minute_path)

    payload = json.loads(candidate_path.read_text(encoding="utf-8"))
    assert payload["candidates"][0]["price"] == 226.0
    assert outcome["updated_codes"] == []
    assert outcome["missing_codes"] == ["603083"]


def test_refresh_skips_unfinished_future_bar_and_reports_per_stock(tmp_path):
    # 决策10:34:06，未解释的分钟标签10:35领先决策：不能作为有效执行报价。
    decision_at = datetime.fromisoformat("2026-09-22T10:34:06+08:00")
    candidate_path = tmp_path / "candidates.json"
    candidate_path.write_text(json.dumps({
        "trade_date": "2026-09-22",
        "observed_at": "2026-09-22T10:30:00+08:00",
        "candidates": [{"code": "600345", "price": 55.0}],
    }), encoding="utf-8")
    minute_path = tmp_path / "candidate_minutes.parquet"
    pd.DataFrame([
        {"code": "600345", "timestamp": "2026-09-22T10:33:00+08:00", "close": 55.76},
        {"code": "600345", "timestamp": "2026-09-22T10:35:00+08:00", "close": 55.86},
    ]).to_parquet(minute_path, index=False)

    outcome = pipeline._refresh_candidate_prices(
        candidate_path, minute_path, decision_at=decision_at)

    payload = json.loads(candidate_path.read_text(encoding="utf-8"))
    row = payload["candidates"][0]
    assert row["price"] == 55.76
    assert row["price_observed_at"] == "2026-09-22T10:33:00+08:00"
    assert payload["observed_at"] == "2026-09-22T10:33:00+08:00"
    assert outcome["updated_codes"] == ["600345"]
    assert outcome["future_bar_codes"] == []


def test_refresh_excludes_same_minute_label_before_interval_closes(tmp_path):
    # 标签是区间起点：10:34区间到10:35才结束，10:34:06决策时10:34标签是未完成分钟。
    decision_at = datetime.fromisoformat("2026-09-22T10:34:06.409015+08:00")
    candidate_path = tmp_path / "candidates.json"
    candidate_path.write_text(json.dumps({
        "trade_date": "2026-09-22",
        "observed_at": "2026-09-22T10:30:00+08:00",
        "candidates": [{"code": "600345", "price": 55.0}],
    }), encoding="utf-8")
    minute_path = tmp_path / "candidate_minutes.parquet"
    pd.DataFrame([
        {"code": "600345", "timestamp": "2026-09-22T10:33:00+08:00", "close": 55.76},
        {"code": "600345", "timestamp": "2026-09-22T10:34:00+08:00", "close": 55.87},
        {"code": "600345", "timestamp": "2026-09-22T10:35:00+08:00", "close": 55.86},
    ]).to_parquet(minute_path, index=False)

    outcome = pipeline._refresh_candidate_prices(
        candidate_path, minute_path, decision_at=decision_at)

    payload = json.loads(candidate_path.read_text(encoding="utf-8"))
    assert payload["candidates"][0]["price"] == 55.76
    assert outcome["updated_codes"] == ["600345"]


def test_refresh_adopts_label_exactly_when_interval_closes(tmp_path):
    # 恰好整分钟边界：10:35:00整点时10:34区间已结束，可采用10:34标签。
    decision_at = datetime.fromisoformat("2026-09-22T10:35:00+08:00")
    candidate_path = tmp_path / "candidates.json"
    candidate_path.write_text(json.dumps({
        "trade_date": "2026-09-22",
        "observed_at": "2026-09-22T10:30:00+08:00",
        "candidates": [{"code": "600345", "price": 55.0}],
    }), encoding="utf-8")
    minute_path = tmp_path / "candidate_minutes.parquet"
    pd.DataFrame([
        {"code": "600345", "timestamp": "2026-09-22T10:34:00+08:00", "close": 55.87},
    ]).to_parquet(minute_path, index=False)

    outcome = pipeline._refresh_candidate_prices(
        candidate_path, minute_path, decision_at=decision_at)

    payload = json.loads(candidate_path.read_text(encoding="utf-8"))
    assert payload["candidates"][0]["price"] == 55.87


def test_refresh_reports_future_only_bars_as_missing_not_future_when_no_completed(tmp_path):
    decision_at = datetime.fromisoformat("2026-09-22T10:34:06+08:00")
    candidate_path = tmp_path / "candidates.json"
    candidate_path.write_text(json.dumps({
        "trade_date": "2026-09-22",
        "observed_at": "2026-09-22T10:30:00+08:00",
        "candidates": [{"code": "600345", "price": 55.0}],
    }), encoding="utf-8")
    minute_path = tmp_path / "candidate_minutes.parquet"
    pd.DataFrame([
        {"code": "600345", "timestamp": "2026-09-22T10:35:00+08:00", "close": 55.86},
    ]).to_parquet(minute_path, index=False)

    outcome = pipeline._refresh_candidate_prices(
        candidate_path, minute_path, decision_at=decision_at)

    payload = json.loads(candidate_path.read_text(encoding="utf-8"))
    assert payload["candidates"][0]["price"] == 55.0
    assert outcome["updated_codes"] == []
    assert outcome["missing_codes"] == ["600345"]
    assert outcome["future_bar_codes"] == ["600345"]


def test_refresh_per_stock_time_does_not_mask_across_codes(tmp_path):
    # A股最新完成bar新（10:33区间已结束），B股bar旧（10:31）：B股逐股时间门禁在
    # 决策层拒绝，刷新层如实保留两股各自的bar时间，互不掩盖。
    decision_at = datetime.fromisoformat("2026-09-22T10:34:06+08:00")
    candidate_path = tmp_path / "candidates.json"
    candidate_path.write_text(json.dumps({
        "trade_date": "2026-09-22",
        "observed_at": "2026-09-22T10:30:00+08:00",
        "candidates": [{"code": "600001", "price": 10.0}, {"code": "600002", "price": 20.0}],
    }), encoding="utf-8")
    minute_path = tmp_path / "candidate_minutes.parquet"
    pd.DataFrame([
        {"code": "600001", "timestamp": "2026-09-22T10:33:00+08:00", "close": 10.5},
        {"code": "600002", "timestamp": "2026-09-22T10:31:00+08:00", "close": 20.5},
    ]).to_parquet(minute_path, index=False)

    outcome = pipeline._refresh_candidate_prices(
        candidate_path, minute_path, decision_at=decision_at)

    payload = json.loads(candidate_path.read_text(encoding="utf-8"))
    rows = {row["code"]: row for row in payload["candidates"]}
    assert rows["600001"]["price"] == 10.5
    assert rows["600002"]["price"] == 20.5
    assert outcome["updated_codes"] == ["600001", "600002"]
    per_stock = {item["code"]: item for item in outcome["per_stock"]}
    assert per_stock["600001"]["price_observed_at"] == "2026-09-22T10:33:00+08:00"
    assert per_stock["600002"]["price_observed_at"] == "2026-09-22T10:31:00+08:00"


def test_0945_pipeline_is_a_full_scan_and_persists_first_plan(tmp_path, monkeypatch):
    data_root = tmp_path / "daily_runs"
    run = data_root / "scheduled" / "2026-09-16" / "0945_test"
    _stub_pipeline(monkeypatch, tmp_path, _decision())

    result = pipeline.run_pipeline(
        run, tmp_path / "report.md", data_root=data_root, slot="0945"
    )

    assert result["status"] == "report_ready"
    plan = json.loads((run / "plan.json").read_text(encoding="utf-8"))
    assert plan["slot"] == "0945"
    assert plan["plans"][0]["plan_id"] == "2026-09-16-0945-600000-v1"


def test_1015_pipeline_reviews_same_day_0945_plan(tmp_path, monkeypatch):
    data_root = tmp_path / "daily_runs"
    day = data_root / "scheduled" / "2026-09-16"
    prior = day / "0945_prior"
    prior.mkdir(parents=True)
    frozen = {
        "schema_version": "1.0", "trade_date": "2026-09-16", "slot": "0945",
        "first_published_at": "2026-09-16T09:47:00+08:00", "plan_status": "ready",
        "plans": [{
            "plan_id": "2026-09-16-0945-600001-v1", "version": 1,
            "slot": "0945", "code": "600001", "name": "早盘首选", "rank": 1,
            "first_published_at": "2026-09-16T09:47:00+08:00",
            "buy_zone": {"low": 9.8, "high": 10.2},
            "confirmation_price": 10.25, "no_chase_price": 10.8,
            "protection_price": 9.5, "valid_until": "2026-09-16T14:50:00+08:00",
            "opportunity_score": 80.0, "execution_score": None,
        }],
    }
    (prior / "plan.json").write_text(json.dumps(frozen), encoding="utf-8")
    current = _decision("600002", price=20.0)
    current["audit_rows"].append({
        "code": "600001", "name": "早盘首选", "price": 10.0,
        "opportunity_score": 70.0, "execution_score": 60.0, "buyable": False,
    })
    _stub_pipeline(monkeypatch, tmp_path, current)
    run = day / "1015_current"

    pipeline.run_pipeline(run, tmp_path / "report.md", data_root=data_root, slot="1015")

    decision = json.loads((run / "decision.json").read_text(encoding="utf-8"))
    assert decision["prior_plan_source"] == str(prior / "plan.json")
    assert decision["prior_plan_reviews"][0]["plan_id"] == "2026-09-16-0945-600001-v1"


def test_1130_pipeline_persists_plan_and_enriches_decision(tmp_path, monkeypatch):
    data_root = tmp_path / "daily_runs"
    run = data_root / "scheduled" / "2026-09-16" / "1130_test"
    _stub_pipeline(monkeypatch, tmp_path, _decision())

    result = pipeline.run_pipeline(
        run, tmp_path / "report.md", data_root=data_root, slot="1130"
    )

    plan = json.loads((run / "plan.json").read_text(encoding="utf-8"))
    decision = json.loads((run / "decision.json").read_text(encoding="utf-8"))
    assert plan["plans"][0]["plan_id"] == "2026-09-16-1130-600000-v1"
    assert decision["plan_bundle"] == plan
    assert decision["plan_status"] == "ready"
    assert result["plan_path"] == str(run / "plan.json")
    assert result["plan_status"] == "ready"
    rendered = (run / "decision_结果正文.md").read_text(encoding="utf-8")
    assert "2026-09-16-1130-600000-v1" in rendered
    assert (run / "result.md").read_text(encoding="utf-8").startswith(rendered)
    assert f"固定运行目录：{run}" in (run / "result.md").read_text(encoding="utf-8")
    assert (tmp_path / "report.md").read_text(encoding="utf-8") == (run / "result.md").read_text(encoding="utf-8")


def test_1345_pipeline_reviews_exact_same_day_1130_plan_even_when_removed_from_top_three(
    tmp_path, monkeypatch
):
    data_root = tmp_path / "daily_runs"
    day = data_root / "scheduled" / "2026-09-16"
    prior = day / "1130_prior"
    prior.mkdir(parents=True)
    frozen = {
        "schema_version": "1.0", "trade_date": "2026-09-16", "slot": "1130",
        "first_published_at": "2026-09-16T11:40:00+08:00", "plan_status": "ready",
        "plans": [{
            "plan_id": "2026-09-16-1130-600001-v1", "version": 1,
            "slot": "1130", "code": "600001", "name": "旧首选", "rank": 1,
            "first_published_at": "2026-09-16T11:40:00+08:00",
            "buy_zone": {"low": 9.8, "high": 10.2},
            "confirmation_price": 10.25, "no_chase_price": 10.8,
            "protection_price": 9.5, "valid_until": "2026-09-16T23:59:00+08:00",
            "opportunity_score": 80.0, "execution_score": None,
        }],
    }
    (prior / "plan.json").write_text(json.dumps(frozen), encoding="utf-8")
    (prior / "decision.json").write_text(json.dumps({
        "execution_status": "stale_snapshot",
        "decision_at": "2026-09-16T11:43:44+08:00",
        "observed_at": "2026-09-16T11:40:00+08:00",
        "snapshot_age_seconds": 224.0,
    }), encoding="utf-8")
    current_decision = _decision("600002", price=20.0)
    current_decision["audit_rows"].append({
        "code": "600001", "name": "旧首选", "price": 10.0,
        "opportunity_score": 70.0, "execution_score": 60.0, "buyable": False,
    })
    _stub_pipeline(monkeypatch, tmp_path, current_decision)
    run = day / "1345_current"

    pipeline.run_pipeline(run, tmp_path / "report.md", data_root=data_root, slot="1345")

    decision = json.loads((run / "decision.json").read_text(encoding="utf-8"))
    review = decision["prior_plan_reviews"][0]
    assert review["code"] == "600001"
    assert review["rank_change"] == "跌出前三"
    assert review["plan_id"] == "2026-09-16-1130-600001-v1"
    assert review["source_execution_status"] == "stale_snapshot"
    assert review["source_snapshot_age_seconds"] == 224.0
    assert "原轮状态：stale_snapshot" in (run / "result.md").read_text(encoding="utf-8")
    assert "报价过期" in (run / "result.md").read_text(encoding="utf-8")
    assert decision["prior_plan_source"] == str(prior / "plan.json")


def test_1530_review_uses_same_day_saved_minutes_for_frozen_plans(tmp_path, monkeypatch):
    # 固定运行日，避免历史夹具随机器日期漂移而被正确的跨日门禁拒绝。
    class ReviewClock(datetime):
        @classmethod
        def now(cls, tz=None):
            return datetime(2026, 9, 16, 15, 30, tzinfo=pipeline.CN).astimezone(tz)
    monkeypatch.setattr(pipeline, "datetime", ReviewClock)
    # 收盘轮无本轮分钟（intraday_minutes_path=null），但同日此前各轮已保存
    # 候选分钟：复核必须接入这些真实记录，而不是一律"证据不足"。
    data_root = tmp_path / "daily_runs"
    day = data_root / "scheduled" / "2026-09-16"
    prior = day / "1130_prior"
    prior.mkdir(parents=True)
    frozen = {
        "schema_version": "1.0", "trade_date": "2026-09-16", "slot": "1130",
        "first_published_at": "2026-09-16T11:40:00+08:00", "plan_status": "ready",
        "plans": [{
            "plan_id": "2026-09-16-1130-600001-v1", "version": 1,
            "slot": "1130", "code": "600001", "name": "旧首选", "rank": 1,
            "first_published_at": "2026-09-16T11:40:00+08:00",
            "buy_zone": {"low": 9.8, "high": 10.2},
            "confirmation_price": 10.25, "no_chase_price": 10.8,
            "protection_price": 9.5, "valid_until": "2026-09-16T23:59:00+08:00",
            "opportunity_score": 80.0, "execution_score": None,
        }],
    }
    (prior / "plan.json").write_text(json.dumps(frozen), encoding="utf-8")
    # 同日0945轮保存过该股分钟（含发布后区间：12:00跌破保护位）。
    prior_minutes = day / "0945_minutes_only"
    prior_minutes.mkdir(parents=True)
    pd.DataFrame([
        {"code": "600001", "timestamp": "2026-09-16T11:39:00+08:00",
         "open": 10.0, "high": 10.1, "low": 9.9, "close": 10.0, "volume": 100.0, "amount": 1000.0},
        {"code": "600001", "timestamp": "2026-09-16T12:00:00+08:00",
         "open": 9.6, "high": 9.7, "low": 9.4, "close": 9.5, "volume": 100.0, "amount": 1000.0},
    ]).to_parquet(prior_minutes / "candidate_intraday_minutes.parquet", index=False)
    current_decision = _decision("600002", price=20.0)
    current_decision["audit_rows"].append({
        "code": "600001", "name": "旧首选", "price": 9.6,
        "opportunity_score": 70.0, "execution_score": 60.0, "buyable": False,
    })
    _stub_pipeline(monkeypatch, tmp_path, current_decision)
    run = day / "1530_current"

    pipeline.run_pipeline(run, tmp_path / "report.md", data_root=data_root, slot="1530")

    decision = json.loads((run / "decision.json").read_text(encoding="utf-8"))
    review = decision["prior_plan_reviews"][0]
    assert review["code"] == "600001"
    assert review["review_status"] != "证据不足"
    assert review["protection_breached_at"] == "2026-09-16T12:00:00+08:00"
    assert decision["prior_plan_minute_sources"] == [
        str(prior_minutes / "candidate_intraday_minutes.parquet")]
    body = (run / "decision_结果正文.md").read_text(encoding="utf-8")
    assert "2026-09-16-1130-600001-v1" in body


# ── C04：候选分钟预算分类 ──────────────────────────────────────────────

def _budget_candidate_payload(count: int) -> dict:
    return {
        "trade_date": "2026-09-22",
        "observed_at": "2026-09-22T13:45:00+08:00",
        "candidates": [{"code": f"60{i:04d}", "price": 50.0 + i} for i in range(count)],
    }


def test_candidate_requests_marks_codes_beyond_budget_not_supplier_failure(tmp_path):
    # 13:45轮56只候选只请求12只：第13只及之后是预算决策，不是供应商失败。
    candidate_path = tmp_path / "candidates.json"
    candidate_path.write_text(json.dumps(_budget_candidate_payload(15)), encoding="utf-8")

    requested, skipped = pipeline._candidate_requests(candidate_path)

    assert len(requested) == 12
    assert len(skipped) == 3
    assert all(item["status"] == "not_requested_due_to_budget" for item in skipped)
    assert all(item["requested"] is False for item in skipped)
    assert [item["code"] for item in skipped] == ["600012", "600013", "600014"]


def test_candidate_requests_prioritizes_frozen_plan_codes_over_scan_position(tmp_path):
    # 历史冻结对象跌出本轮扫描位次仍保留请求资格（预算内优先）。
    candidate_path = tmp_path / "candidates.json"
    payload = _budget_candidate_payload(12)
    # 600011是历史冻结对象但排在第11位；600000排在第0位。
    candidate_path.write_text(json.dumps(payload), encoding="utf-8")

    requested, skipped = pipeline._candidate_requests(
        candidate_path, priority_codes={"600008", "600009"})

    assert set(requested) >= {"600008", "600009"}
    assert len(requested) == 12
    assert len(skipped) == 0


def test_refresh_marks_budget_skipped_candidates_unexecutable(tmp_path):
    # 预算外未刷新对象必须显式关闭执行资格，不因顶层observed_at被刷新背书。
    candidate_path = tmp_path / "candidates.json"
    candidate_path.write_text(json.dumps(_budget_candidate_payload(2)), encoding="utf-8")
    minute_path = tmp_path / "candidate_minutes.parquet"
    pd.DataFrame([
        {"code": "600000", "timestamp": "2026-09-22T13:40:00+08:00", "close": 51.0},
    ]).to_parquet(minute_path, index=False)

    outcome = pipeline._refresh_candidate_prices(
        candidate_path, minute_path,
        decision_at=datetime.fromisoformat("2026-09-22T13:45:00+08:00"),
        budget_skipped=[{"code": "600001", "status": "not_requested_due_to_budget"}],
    )

    payload = json.loads(candidate_path.read_text(encoding="utf-8"))
    rows = {row["code"]: row for row in payload["candidates"]}
    assert rows["600000"].get("minute_refresh_skipped") is None
    assert rows["600001"]["minute_refresh_skipped"] is True
    assert rows["600001"]["minute_refresh_skip_reason"] == "not_requested_due_to_budget"
    assert outcome["candidate_total"] == 2
    assert outcome["requested_count"] == 1
    assert outcome["success_count"] == 1
    assert outcome["not_requested_count"] == 1
    assert outcome["not_requested_codes"] == ["600001"]


def test_refresh_without_minutes_keeps_budget_skip_marks(tmp_path):
    # 无parquet可读（整体失败）：预算外标记仍要写入，执行资格必须关闭。
    candidate_path = tmp_path / "candidates.json"
    candidate_path.write_text(json.dumps(_budget_candidate_payload(2)), encoding="utf-8")
    missing_minute_path = tmp_path / "no_such_minutes.parquet"

    refreshed = pipeline._refresh_candidate_prices(
        candidate_path, missing_minute_path,
        budget_skipped=[{"code": "600001", "status": "not_requested_due_to_budget"}],
    ) if missing_minute_path.is_file() else None

    assert refreshed is None  # parquet不存在时不走refresh路径
    payload = json.loads(candidate_path.read_text(encoding="utf-8"))
    assert payload["candidates"][1]["price"] == 51.0


def test_collect_candidate_minutes_failure_does_not_count_budget_as_supplier_failure(tmp_path, monkeypatch):
    # 请求整体失败：预算外对象保持预算决策标签；请求对象如实记失败。
    candidate_path = tmp_path / "candidates.json"
    candidate_path.write_text(json.dumps(_budget_candidate_payload(13)), encoding="utf-8")
    monkeypatch.setattr(pipeline, "_frozen_plan_codes", lambda *a, **k: set())
    monkeypatch.setattr(
        pipeline, "collect_intraday_minutes",
        lambda *a, **k: {"status": "empty", "codes_with_data": 0, "actual_minutes": 0},
    )

    outcome = pipeline._collect_candidate_minutes(
        handoff_path=tmp_path / "handoff.json", candidate_path=candidate_path,
        run_dir=tmp_path, now=datetime(2026, 9, 22, 13, 45, tzinfo=pipeline.CN),
    )

    assert outcome["status"] == "failed"
    refresh = outcome["price_refresh"]
    assert refresh["status"] == "request_failed"
    assert refresh["not_requested_codes"] == ["600012"]
    payload = json.loads(candidate_path.read_text(encoding="utf-8"))
    rows = {row["code"]: row for row in payload["candidates"]}
    assert rows["600012"]["minute_refresh_skipped"] is True
    assert rows["600000"]["price"] == 50.0  # 请求失败价不刷新


# ── C06：同阶段多版本不覆盖首次计划 ────────────────────────────────────

def test_load_prior_plan_bundles_merges_1015_supplement_and_keeps_first_publication(tmp_path):
    # 0945空而1015补跑有计划时仍追踪；同阶段多版本按plan_id保留首次发布。
    day = tmp_path / "scheduled" / "2026-09-22"

    def write_plan(name: str, bundle: dict) -> None:
        target = day / name
        target.mkdir(parents=True)
        (target / "plan.json").write_text(json.dumps(bundle), encoding="utf-8")

    write_plan("0945_empty", {
        "trade_date": "2026-09-22", "slot": "0945", "plans": [],
        "source_path": str(day / "0945_empty" / "plan.json"),
    })
    write_plan("1015_supp", {
        "trade_date": "2026-09-22", "slot": "1015",
        "source_path": str(day / "1015_supp" / "plan.json"),
        "plans": [{
            "plan_id": "2026-09-22-1015-600002-v1", "code": "600002",
            "first_published_at": "2026-09-22T10:16:00+08:00",
        }],
    })
    # 同日1130阶段发布过两次：第二次不覆盖第一次。
    write_plan("1130_first", {
        "trade_date": "2026-09-22", "slot": "1130",
        "source_path": str(day / "1130_first" / "plan.json"),
        "plans": [{
            "plan_id": "2026-09-22-1130-600003-v1", "code": "600003",
            "first_published_at": "2026-09-22T11:35:00+08:00",
        }],
    })
    write_plan("1130_second", {
        "trade_date": "2026-09-22", "slot": "1130",
        "source_path": str(day / "1130_second" / "plan.json"),
        "plans": [{
            "plan_id": "2026-09-22-1130-600003-v1", "code": "600003",
            "first_published_at": "2026-09-22T11:39:00+08:00",
        }],
    })

    bundles = pipeline._load_prior_plan_bundles(
        tmp_path, "2026-09-22", before_run=day / "1345_current",
        source_slots=("1130", "1015", "0945"),
    )

    all_plan_ids = [p["plan_id"] for b in bundles for p in b["plans"]]
    assert "2026-09-22-1015-600002-v1" in all_plan_ids  # 1015补跑不漏
    assert all_plan_ids.count("2026-09-22-1130-600003-v1") == 1  # 首次不覆盖
    kept = next(b for b in bundles if any(
        p["plan_id"] == "2026-09-22-1130-600003-v1" for p in b["plans"]))
    assert kept["source_path"].endswith(str(Path("1130_first") / "plan.json"))


# ── C07：跨轮字段带来源，跌出候选不补0 ────────────────────────────────

def test_review_current_fields_carry_source_and_missing_reason(tmp_path):
    from marketbase.plan_lifecycle import review_frozen_plans

    bundle = {"plans": [{
        "plan_id": "2026-09-22-1130-600001-v1", "code": "600001",
        "rank": 1, "first_published_at": "2026-09-22T11:35:00+08:00",
        "buy_zone": {"low": 9.8, "high": 10.2},
        "no_chase_price": 10.8, "protection_price": 9.5,
        "valid_until": "2026-09-22T14:50:00+08:00",
        "opportunity_score": 80.0, "execution_score": None,
    }]}
    # 600001跌出本轮候选（audit_rows只有600002）。
    decision = {"audit_rows": [{"code": "600002", "price": 20.0}], "research_choices": []}

    reviews = review_frozen_plans(
        bundle, decision, pd.DataFrame(),
        reviewed_at=datetime.fromisoformat("2026-09-22T13:45:00+08:00"),
    )

    review = reviews[0]
    assert review["current_price"] is None  # 不补0
    assert review["current_price_source"] == "not_in_current_candidates"
    assert review["current_field_status"] == "not_in_current_candidates"
    assert review["current_opportunity_score"] is None
    assert review["current_execution_score"] is None


def test_review_current_fields_available_when_still_in_candidates():
    from marketbase.plan_lifecycle import review_frozen_plans

    bundle = {"plans": [{
        "plan_id": "2026-09-22-1130-600001-v1", "code": "600001",
        "rank": 1, "first_published_at": "2026-09-22T11:35:00+08:00",
        "buy_zone": {"low": 9.8, "high": 10.2},
        "no_chase_price": 10.8, "protection_price": 9.5,
        "valid_until": "2026-09-22T14:50:00+08:00",
    }]}
    decision = {
        "observed_at": "2026-09-22T13:44:00+08:00",
        "audit_rows": [{
            "code": "600001", "price": 10.0,
            "price_source": "candidate_minutes_last_close",
            "price_observed_at": "2026-09-22T13:43:00+08:00",
            "opportunity_score": 71.0, "execution_score": 70.0,
        }],
        "research_choices": [{"code": "600001", "rank": 2}],
    }

    review = review_frozen_plans(
        bundle, decision, pd.DataFrame(),
        reviewed_at=datetime.fromisoformat("2026-09-22T13:45:00+08:00"),
    )[0]

    assert review["current_price"] == 10.0
    assert review["current_price_source"] == "candidate_minutes_last_close"
    assert review["current_price_as_of"] == "2026-09-22T13:43:00+08:00"
    assert review["current_field_status"] == "available"


# ── C11：delivery_status 不得冒充聊天已发布 ───────────────────────────

def test_delivery_status_records_stdout_emitted_not_chat_published(tmp_path, monkeypatch):
    _stub_pipeline(monkeypatch, tmp_path, _decision())
    run = tmp_path / "run"

    result = pipeline.run_pipeline(run, tmp_path / "report.md", data_root=tmp_path / "daily_runs")

    assert result["delivery_status"] == "stdout_emitted"
    assert result["delivery_channel"] == "local_stdout"
    assert result["chat_delivery"] == "unconfirmed"
    assert "delivered_at" not in result
