"""Run collection, fixed handoffs, scan, decision and report as one bounded job."""
from __future__ import annotations

import argparse
from datetime import datetime, time
import json
from pathlib import Path
import sys
from typing import Mapping

import pandas as pd

from marketbase.scheduled_workflow import CN, ROOT, _save, preflight, run_stage
from marketbase.intraday_collector import collect_intraday_minutes
from marketbase.minute_time import completed_minute_mask
from marketbase.plan_lifecycle import (
    _minute_timestamps_utc,  # pyright: ignore[reportPrivateUsage]
    freeze_plan_bundle,
    review_frozen_plans,
)
from strategies.full_market_t1 import compute_execution_fee_adjusted_rr


def _first_number(*values: object) -> float | None:
    """返回第一个可解析为有限正数的值，否则None。"""
    for value in values:
        try:
            number = float(value)  # type: ignore[arg-type]
        except (TypeError, ValueError):
            continue
        if number > 0 and number == number:  # 排除NaN
            return number
    return None


def _load_prior_plan_bundles(
    data_root: Path, trade_date: str, *, before_run: Path,
    source_slots: tuple[str, ...],
) -> list[dict[str, object]]:
    """Load every published same-day frozen bundle for the source slots.

    C06：同阶段可能存在多个已发布版本（如1015补跑覆盖0945后又发布自己的
    1130版）。复核必须合并全部版本并按 plan_id 保留首次发布的那份，
    新版本显式 supersedes 而不覆盖首次价格。
    """
    day = data_root / "scheduled" / trade_date
    if not day.exists():
        return []
    bundles: list[tuple[str, dict[str, object]]] = []
    for path in sorted(day.iterdir(), key=lambda item: item.name):
        if not path.is_dir() or path == before_run:
            continue
        if not any(path.name.startswith(f"{slot}_") for slot in source_slots):
            continue
        plan_path = path / "plan.json"
        if not plan_path.is_file():
            continue
        try:
            payload = json.loads(plan_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if payload.get("trade_date") != trade_date:
            continue
        # 实际路径优先于bundle自报source_path（手工构造的bundle可能缺该键）。
        payload["source_path"] = str(plan_path)
        bundles.append((str(plan_path), payload))
    if not bundles:
        return []
    # 按 plan_id 保留首次发布版本：目录序即发布序（目录名含HHMMSS）。
    # 注意：同plan_id跨bundle时，取目录序最早的bundle，保证首次发布胜出。
    first_by_plan_id: dict[str, dict[str, object]] = {}
    order: list[str] = []
    for plan_path, bundle in bundles:
        for plan in bundle.get("plans", []):
            if not isinstance(plan, Mapping):
                continue
            plan_id = str(plan.get("plan_id", "") or "")
            if not plan_id:
                continue
            if plan_id not in first_by_plan_id:
                first_by_plan_id[plan_id] = bundle
                order.append(plan_id)
    kept_bundles: list[dict[str, object]] = []
    seen_paths: set[str] = set()
    for plan_id in order:
        bundle = first_by_plan_id[plan_id]
        path_key = str(bundle.get("source_path", ""))
        if path_key not in seen_paths:
            seen_paths.add(path_key)
            kept_bundles.append(bundle)
    # bundle内计划去重：保留first_published_at最早的plan，其余标superseded。
    for bundle in kept_bundles:
        plans = [p for p in bundle.get("plans", []) if isinstance(p, Mapping)]
        deduped: list[dict[str, object]] = []
        seen_ids: set[str] = set()
        for plan in plans:
            plan_id = str(plan.get("plan_id", "") or "")
            if plan_id and plan_id not in seen_ids:
                seen_ids.add(plan_id)
                deduped.append(dict(plan))
        superseded = len(plans) - len(deduped)
        bundle["plans"] = deduped
        if superseded:
            bundle["superseded_plan_count"] = superseded
    return kept_bundles


def _find_prior_plans(
    data_root: Path, trade_date: str, *, before_run: Path,
    source_slots: tuple[str, ...] = ("1130",),
) -> list[Path]:
    """Return the newest valid frozen bundle for every requested source slot."""
    day = data_root / "scheduled" / trade_date
    if not day.exists():
        return []
    found: list[Path] = []
    for source_slot in source_slots:
        candidates = [
            path / "plan.json"
            for path in day.iterdir()
            if path.is_dir() and path != before_run and path.name.startswith(f"{source_slot}_")
            and (path / "plan.json").is_file()
        ]
        for path in sorted(candidates, key=lambda item: item.parent.name, reverse=True):
            try:
                payload = json.loads(path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                continue
            if payload.get("trade_date") == trade_date and payload.get("slot") == source_slot:
                found.append(path)
                break
    return found


def _find_prior_plan(
    data_root: Path, trade_date: str, *, before_run: Path,
    source_slots: tuple[str, ...] = ("1130",),
) -> Path | None:
    """Compatibility helper for callers that need only the highest-priority bundle."""
    plans = _find_prior_plans(data_root, trade_date, before_run=before_run, source_slots=source_slots)
    return plans[0] if plans else None


def _collection_command(handoff: Path, data_root: Path, slot: str | None) -> list[str]:
    command = [
        sys.executable, str(ROOT / "local_workflow.py"),
        "--data-root", str(data_root),
    ]
    if slot != "1530":
        command.append("--daily-cache-only")
    if slot in {"0945", "1015", "1130", "1345", "1430"}:
        command.append("--defer-intraday-minutes")
    command.extend(["collect", "--handoff-output", str(handoff)])
    return command


def _load_minutes(handoff: dict) -> pd.DataFrame:
    raw_path = handoff.get("intraday_minutes_path")
    if not raw_path:
        return pd.DataFrame()
    path = Path(str(raw_path))
    if not path.is_file():
        return pd.DataFrame()
    try:
        return pd.read_parquet(path)
    except (OSError, ValueError, ImportError):
        return pd.DataFrame()


def _load_same_day_review_minutes(
    data_root: Path, trade_date: str, *, before_run: Path, current_minutes: pd.DataFrame,
) -> tuple[pd.DataFrame, list[str]]:
    """Locate same-day saved candidate minutes for frozen-plan review.

    1530等收盘轮不再采集分钟，但历史计划复核需要首次发布时间之后的真实分钟。
    同日此前各轮已保存的 candidate_intraday_minutes.parquet 就是可核验证据；
    证据范围截断仍由 review_frozen_plans 按首次发布时间完成，此处只做合并。
    """
    frames: list[pd.DataFrame] = []
    sources: list[str] = []
    if not current_minutes.empty:
        frames.append(current_minutes)
    day_dir = data_root / "scheduled" / trade_date
    if day_dir.is_dir():
        for path in sorted(day_dir.iterdir()):
            if not path.is_dir() or path == before_run:
                continue
            minute_path = path / "candidate_intraday_minutes.parquet"
            if not minute_path.is_file():
                continue
            try:
                frame = pd.read_parquet(minute_path)
            except (OSError, ValueError, ImportError):
                continue
            if frame.empty:
                continue
            frames.append(frame)
            sources.append(str(minute_path))
    if not frames:
        return pd.DataFrame(), sources
    combined = pd.concat(frames, ignore_index=True)
    combined = combined.sort_values(["code", "timestamp"]).drop_duplicates(
        subset=["code", "timestamp"], keep="last"
    ).reset_index(drop=True)
    return combined, sources


def _backfill_review_minutes(
    review_minutes: pd.DataFrame, prior_bundles: list[dict], *,
    reviewed_at: datetime, run_dir: Path,
) -> tuple[pd.DataFrame, dict[str, object]]:
    """Boundedly backfill missing post-publication minutes for reviewed plans.

    复验要求：合并已有分钟后逐股检查首次发布时间后的覆盖；缺口对象有界补采
    （腾讯分钟接口返回当日全序列，收盘后仍可取），仍失败时如实保留证据不足。
    """
    needed: list[str] = []
    for bundle in prior_bundles:
        for plan in bundle.get("plans", []):
            if not isinstance(plan, Mapping):
                continue
            code = str(plan.get("code", "")).zfill(6)
            if code in needed:
                continue
            published_text = plan.get("first_published_at")
            if not isinstance(published_text, str):
                continue
            try:
                published = pd.Timestamp(datetime.fromisoformat(published_text)).tz_convert("UTC")
            except (ValueError, TypeError):
                continue
            frame = review_minutes
            if frame.empty or "code" not in frame:
                has_post = False
            else:
                stamps = _minute_timestamps_utc(frame.loc[frame["code"].astype(str).str.zfill(6) == code, "timestamp"])
                has_post = bool((stamps > published).any())
            if not has_post:
                needed.append(code)
    audit: dict[str, object] = {"requested_codes": needed, "collected_codes": [], "failed": {}}
    if not needed:
        return review_minutes, audit
    trade_date = reviewed_at.astimezone(CN).date().isoformat()
    minute_path = run_dir / "review_backfill_minutes.parquet"
    try:
        backfill_audit = collect_intraday_minutes(
            needed, minute_path, target_date=trade_date, start_time="09:30",
            batch_size=len(needed), batch_interval=0.0, max_workers=min(8, len(needed)),
            resume=False, observed_at=reviewed_at, session_phase="review_backfill",
        )
        if minute_path.is_file() and backfill_audit.get("codes_with_data"):
            extra = pd.read_parquet(minute_path)
            frames = [review_minutes, extra] if not review_minutes.empty else [extra]
            combined = pd.concat(frames, ignore_index=True)
            combined = combined.sort_values(["code", "timestamp"]).drop_duplicates(
                subset=["code", "timestamp"], keep="last"
            ).reset_index(drop=True)
            audit["collected_codes"] = sorted(
                set(needed) & set(extra["code"].astype(str).str.zfill(6)))
            audit["status"] = "collected"
            return combined, audit
        audit["status"] = "empty"
        return review_minutes, audit
    except Exception as exc:  # noqa: BLE001 - review evidence must not break the round
        audit["status"] = "failed"
        audit["error"] = str(exc)
        return review_minutes, audit


CANDIDATE_MINUTE_BUDGET = 12


def _frozen_plan_codes(
    data_root: Path | None, trade_date: str | None, *, before_run: Path,
) -> set[str]:
    """Codes already holding a frozen plan today — minute-budget first priority.

    C04：历史冻结对象不因跌出本轮前三丢失。找不到冻结计划时返回空集，
    退化为纯扫描位次排序，不影响首次运行。
    """
    if data_root is None or trade_date is None:
        return set()
    try:
        plans = _find_prior_plans(data_root, str(trade_date), before_run=before_run)
    except OSError:
        return set()
    codes: set[str] = set()
    for path in plans:
        try:
            bundle = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        for plan in bundle.get("plans", []):
            if not isinstance(plan, Mapping):
                continue
            code = str(plan.get("code", "")).strip().zfill(6)
            if len(code) == 6 and code.isdigit():
                codes.add(code)
    return codes


def _candidate_requests(
    candidate_path: Path, *, limit: int = CANDIDATE_MINUTE_BUDGET,
    priority_codes: set[str] | None = None,
) -> tuple[list[str], list[dict[str, object]]]:
    """Bounded candidate-minute requests with auditable priority triage.

    返回（请求数组, 全候选分类数组）。超出预算的候选标记
    not_requested_due_to_budget——这是预算决策，不是供应商失败；
    历史冻结对象即使跌出本轮前三也保留请求资格。
    """
    payload = json.loads(candidate_path.read_text(encoding="utf-8"))
    rows = payload.get("candidates", [])
    if not isinstance(rows, list):
        raise ValueError("candidate payload candidates must be a list")
    ranked: list[tuple[int, str]] = []
    skipped: list[dict[str, object]] = []
    seen: set[str] = set()
    for position, row in enumerate(rows):
        if not isinstance(row, dict):
            continue
        code = str(row.get("code", "")).strip().zfill(6)
        if len(code) != 6 or not code.isdigit() or code in seen:
            continue
        seen.add(code)
        # 优先级：历史冻结对象 > 扫描位次。冻结对象跌出前三仍排在预算内。
        priority = 0 if priority_codes and code in priority_codes else position + 1
        ranked.append((priority, code))
    ranked.sort()
    requested = [code for _, code in ranked[:limit]]
    for priority, code in ranked[limit:]:
        skipped.append({
            "code": code, "status": "not_requested_due_to_budget",
            "priority": priority, "requested": False,
        })
    return requested, skipped


def _candidate_codes(candidate_path: Path, *, limit: int = CANDIDATE_MINUTE_BUDGET) -> list[str]:
    """Keep minute requests bounded and limited to the already-selected leaders."""
    codes, _ = _candidate_requests(candidate_path, limit=limit)
    return codes


def _refresh_candidate_prices(
    candidate_path: Path, minute_path: Path, *, decision_at: datetime | None = None,
    budget_skipped: list[dict[str, object]] | None = None,
) -> dict[str, object]:
    """Replace scan-time candidate prices with the newest collected minute close.

    The scan discovers candidates.  Execution must use the later candidate-only
    collection, otherwise a stock can leave its buy zone while the pipeline is
    still preparing the report.

    使用逐行声明的标签语义判断完成边界；旧文件无声明时保守等到下一分钟。
    采集时尚未结束的bar不会因晚些读取而自动成为已完成报价。
    逐股过滤：一只股的新鲜报价不为其他股票背书。
    """
    payload = json.loads(candidate_path.read_text(encoding="utf-8"))
    rows = payload.get("candidates", [])
    if not isinstance(rows, list):
        raise ValueError("candidate payload candidates must be a list")
    skipped_codes = {
        str(item.get("code", "")).zfill(6)
        for item in (budget_skipped or [])
        if isinstance(item, dict)
    }

    minutes = pd.read_parquet(minute_path)
    required = {"code", "timestamp", "close"}
    if minutes.empty or not required.issubset(minutes.columns):
        return {
            "status": "no_usable_prices",
            "updated_codes": [],
            "missing_codes": _candidate_codes(candidate_path),
            "not_requested_codes": sorted(skipped_codes),
        }
    working = minutes.copy()
    working["code"] = working["code"].astype(str).str.replace(r"\.0$", "", regex=True).str.zfill(6)
    working["timestamp"] = pd.to_datetime(working["timestamp"], errors="coerce")
    if working["timestamp"].dt.tz is None:
        # 源约定为北京时间（腾讯分钟标签），本地化到CN，不依赖机器默认时区。
        working["timestamp"] = working["timestamp"].dt.tz_localize(CN)
    else:
        working["timestamp"] = working["timestamp"].dt.tz_convert(CN)
    working["close"] = pd.to_numeric(working["close"], errors="coerce")
    working = working.dropna(subset=["timestamp", "close"])
    working = working[working["close"].gt(0)].sort_values("timestamp")
    if decision_at is not None:
        working = working.loc[completed_minute_mask(working, decision_at)]

    requested_codes: list[str] = []
    updated: list[str] = []
    missing: list[str] = []
    failed: list[str] = []
    future_codes: list[str] = []
    per_stock: list[dict[str, object]] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        code = str(row.get("code", "")).strip().zfill(6)
        if code in skipped_codes:
            # C04：预算外未请求——预算决策而非供应商失败。快扫价不刷新，
            # 且必须显式关闭该股本轮执行资格（决策层按该标记拒绝）。
            row["minute_refresh_skipped"] = True
            row["minute_refresh_skip_reason"] = "not_requested_due_to_budget"
            per_stock.append({
                "code": code, "status": "not_requested_due_to_budget", "requested": False,
            })
            continue
        requested_codes.append(code)
        stock_minutes = working[working["code"] == code] if not working.empty else working
        if stock_minutes.empty:
            if decision_at is not None and not minutes[
                minutes["code"].astype(str).str.zfill(6) == code
            ].empty:
                future_codes.append(code)
            missing.append(code)
            per_stock.append({"code": code, "status": "no_completed_bar"})
            continue
        latest = stock_minutes.iloc[-1]
        stamp = pd.Timestamp(latest["timestamp"])
        row.setdefault("scan_price", row.get("price"))
        row["price"] = round(float(latest["close"]), 4)
        row["price_source"] = "candidate_minutes_last_close"
        row["price_observed_at"] = stamp.isoformat()
        row.pop("minute_refresh_skipped", None)
        row.pop("minute_refresh_skip_reason", None)
        updated.append(code)
        # C03：执行RR按刷新价独立重算，与计划参考RR（buy_high口径）分离。
        entry_rr, rr_reason = compute_execution_fee_adjusted_rr(
            entry_price=row["price"],
            protect=_first_number(row.get("protect"), row.get("protection_price")),
            target_1_low=_first_number(row.get("sell1_low"), row.get("target_1_low")),
        )
        row["execution_fee_adjusted_rr"] = entry_rr
        row["execution_fee_adjusted_rr_reason"] = None if entry_rr is not None else rr_reason
        row["execution_fee_adjusted_rr_as_of"] = stamp.isoformat()
        per_stock.append({
            "code": code, "price": row["price"], "price_observed_at": stamp.isoformat(),
            "source": "candidate_minutes_last_close",
            "execution_fee_adjusted_rr": entry_rr,
            "execution_fee_adjusted_rr_reason": rr_reason if entry_rr is None else None,
        })

    if updated:
        payload["scan_observed_at"] = payload.get("observed_at")
        refreshed_stamp = max(
            pd.Timestamp(row["price_observed_at"]) for row in rows
            if isinstance(row, dict) and row.get("price_observed_at")
        )
        payload["observed_at"] = refreshed_stamp.isoformat()
    # C04：对账三元组——候选总数 = 请求数 + 预算外未请求数；
    # 请求内再分刷新成功/无完成bar/供应商失败，预算外不计入供应商失败。
    payload["execution_price_refresh"] = {
        "status": "refreshed" if updated else "no_usable_prices",
        "candidate_total": len(requested_codes) + len(skipped_codes),
        "requested_count": len(requested_codes),
        "success_count": len(updated),
        "not_requested_count": len(skipped_codes),
        "not_requested_codes": sorted(skipped_codes),
        "updated_codes": updated,
        "missing_codes": missing,
        "failed_codes": failed,
        "future_bar_codes": future_codes,
        "per_stock": per_stock,
        "source": str(minute_path.resolve()),
    }
    _save(candidate_path, payload)
    return payload["execution_price_refresh"]


def _collect_candidate_minutes(
    *, handoff_path: Path, candidate_path: Path, run_dir: Path, now: datetime,
    data_root: Path | None = None, trade_date: str | None = None,
) -> dict[str, object]:
    """Attach same-round minute evidence only for post-screening candidates.

    The full-market scan remains complete.  This bounded follow-up only changes
    the execution evidence scope, so absent or failed minute data still closes
    execution in the decision layer.

    C04：预算内请求优先覆盖正式研究对象（扫描位次）与历史冻结对象
    （即使跌出前三）；超出预算的候选标记 not_requested_due_to_budget，
    对账字段（requested/success/not_requested）与候选总数对齐。
    """
    local_now = now.astimezone(CN)
    if not time(9, 30) <= local_now.time() < time(15, 0):
        return {"status": "not_requested", "reason": "outside_trading_session"}
    priority_codes = _frozen_plan_codes(data_root, trade_date, before_run=run_dir)
    codes, budget_skipped = _candidate_requests(candidate_path, priority_codes=priority_codes)
    if not codes:
        return {"status": "not_requested", "reason": "no_screened_candidates"}

    lunch_retrieve = time(11, 30) <= local_now.time() < time(13, 0)
    # 午休允许补取上午已完成的真实分钟；截止时间由分钟自带时间戳保留，
    # 不制造午休bar，也不把11:30报价改写成当前时间。
    start_time = "09:30" if lunch_retrieve or local_now.time() < time(13, 0) else "13:00"
    minute_path = run_dir / "candidate_intraday_minutes.parquet"
    audit = collect_intraday_minutes(
        codes, minute_path, target_date=local_now.date().isoformat(), start_time=start_time,
        batch_size=len(codes), batch_interval=0.0, max_workers=min(8, len(codes)),
        resume=False, observed_at=local_now,
        session_phase="lunch_morning_retrieve" if lunch_retrieve else "candidate_only",
    )
    audit = {**audit, "scope": "screened_candidates", "requested_codes": codes}
    _save(run_dir / "candidate_minutes_audit.json", audit)
    if not minute_path.is_file() or not audit.get("codes_with_data"):
        # 请求整体失败：请求对象记request_failed，预算外对象仍是预算决策，
        # 两者都必须显式关闭执行资格，不能把预算外算作供应商失败。
        failure_refresh = _refresh_candidate_prices(
            candidate_path, minute_path, decision_at=local_now,
            budget_skipped=budget_skipped,
        ) if minute_path.is_file() else None
        if failure_refresh is None:
            # 无parquet可读：直接在候选payload上打预算外关闭标记并保存。
            try:
                payload = json.loads(candidate_path.read_text(encoding="utf-8"))
            except (OSError, json.JSONDecodeError):
                payload = None
            skipped_codes = sorted(
                str(item.get("code", "")).zfill(6) for item in budget_skipped)
            if isinstance(payload, dict) and isinstance(payload.get("candidates"), list):
                for row in payload["candidates"]:
                    if not isinstance(row, dict):
                        continue
                    if str(row.get("code", "")).zfill(6) in set(skipped_codes):
                        row["minute_refresh_skipped"] = True
                        row["minute_refresh_skip_reason"] = "not_requested_due_to_budget"
                _save(candidate_path, payload)
            failure_refresh = {
                "status": "request_failed", "requested_codes": codes,
                "not_requested_codes": skipped_codes,
            }
        return {**audit, "status": "failed", "price_refresh": failure_refresh,
                "not_requested_due_to_budget": budget_skipped}

    handoff = json.loads(handoff_path.read_text(encoding="utf-8"))
    source_audit = Path(str(handoff["data_audit_path"]))
    data_audit = json.loads(source_audit.read_text(encoding="utf-8"))
    old_reasons = [str(item) for item in data_audit.get("quality_reason_codes", [])]
    data_audit.update(
        quality_status="partial",
        quality_reason_codes=list(dict.fromkeys(["candidate_minutes_only", *old_reasons])),
        intraday_minutes=audit,
        minute_continuity={
            "status": "collected", "scope": "screened_candidates",
            "actual_minutes": int(audit.get("actual_minutes", 0)),
            "total_stocks": int(audit.get("codes_with_data", 0)),
        },
    )
    revised_audit = run_dir / "data_audit_candidate_minutes.json"
    _save(revised_audit, data_audit)
    handoff["intraday_minutes_path"] = str(minute_path.resolve())
    handoff["data_audit_path"] = str(revised_audit.resolve())
    handoff["minute_evidence_scope"] = "screened_candidates"
    _save(handoff_path, handoff)
    price_refresh = _refresh_candidate_prices(
        candidate_path, minute_path, decision_at=local_now,
        budget_skipped=budget_skipped,
    )
    return {
        **audit,
        "status": "collected",
        "path": str(minute_path),
        "price_refresh": price_refresh,
        "not_requested_due_to_budget": budget_skipped,
    }


def run_pipeline(run_dir: Path, report_path: Path, *, data_root: Path | None = None,
                 collection_timeout: float = 900, scan_timeout: float = 180,
                 decision_timeout: float = 90, slot: str | None = None) -> dict:
    run_dir = run_dir.resolve()
    report_path = report_path.resolve()
    if report_path.exists():
        raise FileExistsError(report_path)
    run_dir.mkdir(parents=True, exist_ok=False)
    data_root = (data_root or ROOT / "data/daily_runs").resolve()
    started = datetime.now(CN)
    result = {"status": "running", "started_at": started.isoformat(), "steps": {},
              "run_dir": str(run_dir), "report_path": str(report_path),
              "delivery_status": "pending", "only_choose_one": None}
    step = "preflight"
    body = ""
    try:
        check = preflight(data_root / "cache/trade_calendar.csv", [data_root, report_path.parent])
        result["preflight"] = check
        if check["status"] == "non_trading_day":
            result["status"] = "non_trading_day"
            _save(run_dir / "result.json", result)
            return result
        if check["status"] != "ready":
            raise RuntimeError(json.dumps(check, ensure_ascii=False))

        handoff = run_dir / "handoff.json"
        candidates = run_dir / "candidates.json"
        decision_path = run_dir / "decision.json"
        stages_dir = run_dir / "stages"
        stages_dir.mkdir()

        def execute(name: str, command: list[str], timeout: float) -> None:
            nonlocal step
            step = name
            outcome = run_stage(command, stages_dir / f"{name}.json", timeout, ROOT)
            result["steps"][name] = outcome
            _save(run_dir / "result.json", result)
            if outcome["status"] != "stage_succeeded":
                raise RuntimeError(json.dumps(outcome, ensure_ascii=False))

        effective_slot = slot or (run_dir.name.split("_", 1)[0] if "_" in run_dir.name else None)
        execute("collection", _collection_command(handoff, data_root, slot), collection_timeout)
        fixed = json.loads(handoff.read_text(encoding="utf-8"))
        observed = datetime.fromisoformat(fixed["generated_at"])
        if observed.tzinfo is None or observed.astimezone(CN).date() != started.date():
            raise ValueError("handoff date does not match this run")
        result["observed_at"] = observed.isoformat()
        execute("scan", [sys.executable, str(ROOT / "fast_t1_scan.py"), "--fresh", "0",
            "--data-root", str(data_root.parent), "--candidate-output", str(candidates),
            "--html", str(run_dir / "scan.html")], scan_timeout)
        json.loads(candidates.read_text(encoding="utf-8"))
        if effective_slot in {"0945", "1015", "1130", "1345", "1430"}:
            # Candidate-minute failures are execution evidence failures, not a
            # reason to suppress the research result.  The decision layer
            # receives no minute path on failure and therefore fails closed.
            step = "candidate_minutes"
            try:
                minute_outcome = _collect_candidate_minutes(
                    handoff_path=handoff, candidate_path=candidates, run_dir=run_dir,
                    now=datetime.now(CN), data_root=data_root,
                    trade_date=started.date().isoformat(),
                )
            except Exception as exc:  # noqa: BLE001 - preserve a deliverable failure result.
                minute_outcome = {"status": "failed", "error": str(exc)}
            result["steps"][step] = minute_outcome
            _save(run_dir / "result.json", result)
            fixed = json.loads(handoff.read_text(encoding="utf-8"))
        execute("decision", [sys.executable, str(ROOT / "local_workflow.py"),
            "--data-root", str(data_root), "full-market-t1", "--candidate-union", str(candidates),
            "--handoff", str(handoff), "--decision-at", datetime.now(CN).isoformat(),
            "--output", str(decision_path)], decision_timeout)
        decision = json.loads(decision_path.read_text(encoding="utf-8"))
        for field in ["research_status", "execution_status", "pipeline_status", "only_choose_one"]:
            if field not in decision:
                raise ValueError(f"decision missing field: {field}")
        if effective_slot in {"0945", "1015", "1130", "1345", "1430", "1530"}:
            from local_workflow import format_decision_result

            # 候选分钟阶段结果随决策一起进入正文，阶段失败或未请求不可静默消失。
            decision["candidate_minutes"] = result["steps"].get("candidate_minutes")
            from marketbase.next_session_review import calendar_days, review_from_handoff
            published_at = datetime.now(CN)
            plan_bundle = freeze_plan_bundle(
                decision, slot=effective_slot, published_at=published_at, source_path=decision_path, trading_calendar=calendar_days(data_root)
            )
            plan_path = run_dir / "plan.json"
            _save(plan_path, plan_bundle)
            decision["plan_bundle"] = plan_bundle
            decision["plan_status"] = plan_bundle["plan_status"]
            result.update(plan_path=str(plan_path), plan_status=plan_bundle["plan_status"])

            review_sources = {
                # C06：1130复核需覆盖早盘0945与补跑1015——9/22早盘1015补跑的
                # 长江通信曾因只有0945来源而未进入午间跟踪。
                "1015": ("0945",),
                "1130": ("1015", "0945"),
                "1345": ("1130", "1015", "0945"),
                "1430": ("1130", "1015", "0945"),
                "1530": ("1130", "1015", "0945"),
            }
            if effective_slot in review_sources:
                trade_date = str(decision.get("trade_date") or started.date().isoformat())
                # C06：加载同日全部已发布bundle（含1015补跑），按plan_id保留
                # 首次发布版本；同阶段多版本不覆盖首次价格。
                prior_bundles = _load_prior_plan_bundles(
                    data_root, trade_date, before_run=run_dir,
                    source_slots=review_sources[effective_slot],
                )
                prior_paths = [Path(str(b.get("source_path"))) for b in prior_bundles]
                if prior_bundles:
                    # 历史复核分钟证据：本轮handoff分钟之外，合并同日此前各轮已保存的
                    # 候选分钟文件；不覆盖current_minutes，只补充收盘轮缺失的证据。
                    review_minutes, minute_sources = _load_same_day_review_minutes(
                        data_root, trade_date, before_run=run_dir,
                        current_minutes=_load_minutes(fixed),
                    )
                    # 逐股检查发布后覆盖；缺口对象有界补采，仍失败如实证据不足。
                    review_minutes, backfill_audit = _backfill_review_minutes(
                        review_minutes, prior_bundles, reviewed_at=published_at, run_dir=run_dir,
                    )
                    if backfill_audit.get("collected_codes"):
                        minute_sources = [*minute_sources, str((run_dir / "review_backfill_minutes.parquet").resolve())]
                    reviews = []
                    for bundle in prior_bundles:
                        source_decision_path = Path(str(bundle["source_path"])).with_name("decision.json")
                        try:
                            source_decision = json.loads(source_decision_path.read_text(encoding="utf-8"))
                        except (OSError, json.JSONDecodeError):
                            source_decision = {}
                        source_fields = {
                            f"source_{field}": source_decision.get(field)
                            for field in ("execution_status", "decision_at", "observed_at", "snapshot_age_seconds")
                        }
                        reviews.extend(
                            {**review, **source_fields}
                            for review in review_frozen_plans(
                                bundle, decision, review_minutes, reviewed_at=published_at
                            )
                        )
                    # 找到计划文件但内部无冻结对象时，明确无对象可复核，
                    # 不能与逐只复核完成混为同一个 reviewed 状态。
                    has_frozen = any(bundle.get("plans") for bundle in prior_bundles)
                    decision["prior_plan_source"] = str(prior_paths[0])
                    decision["prior_plan_sources"] = [str(path) for path in prior_paths]
                    decision["prior_plan_slot"] = prior_bundles[0].get("slot")
                    decision["prior_plan_review_status"] = "reviewed" if has_frozen else "reviewed_empty"
                    decision["prior_plan_reviews"] = reviews
                    decision["prior_plan_minute_sources"] = minute_sources
                    decision["prior_plan_minute_backfill"] = backfill_audit
                else:
                    decision["prior_plan_source"] = None
                    decision["prior_plan_sources"] = []
                    decision["prior_plan_slot"] = review_sources[effective_slot][0]
                    decision["prior_plan_review_status"] = "missing"
                    decision["prior_plan_reviews"] = []
            try:
                decision["next_session_review"] = review_from_handoff(data_root, datetime.now(CN), fixed, decision)
            except Exception as exc:
                decision["next_session_review"] = {"status": "failed", "error": str(exc), "reviews": []}
            _save(run_dir / "next_session_review.json", decision["next_session_review"])
            decision["strategy_version"] = "9.0.0"
            _save(decision_path, decision)
            body = format_decision_result(decision)
            decision_path.with_name("decision_结果正文.md").write_text(body, encoding="utf-8")
        else:
            body = decision_path.with_name("decision_结果正文.md").read_text(encoding="utf-8")
        if not body.strip():
            raise ValueError("decision result body is empty")
        result.update(status="report_ready", decision_path=str(decision_path),
                      research_status=decision["research_status"], execution_status=decision["execution_status"],
                      pipeline_status=decision["pipeline_status"], only_choose_one=decision["only_choose_one"])
    except Exception as exc:
        result.update(status="pipeline_error", failed_step=step, error=str(exc),
                      research_status="not_generated", execution_status="blocked", pipeline_status="pipeline_error")
        body = (f"# 定时分析运行失败\n\n研究首选：未生成；研究前三：未生成。\n\n"
                f"执行首选：暂无；only_choose_one=null。\n\n"
                f"研究状态：not_generated；执行状态：blocked；程序状态：pipeline_error。\n\n"
                f"失败步骤：{step}\n\n错误：{exc}\n\n"
                f"阶段记录和原始日志：{run_dir}\n\n失败不能解释为全市场没有机会。\n")
        log = run_dir / "stages" / f"{step}.log"
        if log.exists():
            body += "\n日志末尾：\n```text\n" + log.read_text(encoding="utf-8", errors="replace")[-3000:] + "\n```\n"
    result["completed_at"] = datetime.now(CN).isoformat()
    body += (f"\n\n实际运行开始：{result['started_at']}；结束：{result['completed_at']}。\n"
             f"固定运行目录：{run_dir}\n")
    (run_dir / "result.md").write_text(body, encoding="utf-8")
    try:
        report_path.parent.mkdir(parents=True, exist_ok=True)
        with report_path.open("x", encoding="utf-8") as handle:
            handle.write(body)
        result["report_status"] = "written"
    except OSError as exc:
        result.update(report_status="failed", report_error=str(exc))
    # C11：终端stdout+本地文件只证明"已写出"，不能冒充聊天已送达。
    # 聊天送达须由实际交付层凭可核验消息回执记录（关联run_id）；
    # 本层无回执时保持unconfirmed，不自行宣称已送达。
    _save(run_dir / "result.json", result)
    print("结果正文开始\n" + body + "\n结果正文结束")
    if result.get("report_status") == "written" and result.get("status") in {"report_ready", "non_trading_day"}:
        result["delivery_status"] = "stdout_emitted"
        result["delivery_channel"] = "local_stdout"
        result["emitted_at"] = datetime.now(CN).isoformat()
        result["chat_delivery"] = "unconfirmed"
        _save(run_dir / "result.json", result)
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--slot", choices=["0945", "1015", "1130", "1345", "1430", "1530"], required=True)
    parser.add_argument("--data-root", type=Path, default=ROOT / "data/daily_runs")
    parser.add_argument("--collection-timeout", type=float, default=900)
    parser.add_argument("--scan-timeout", type=float, default=180)
    parser.add_argument("--decision-timeout", type=float, default=90)
    args = parser.parse_args()
    now = datetime.now(CN)
    run = args.data_root / "scheduled" / now.strftime("%Y-%m-%d") / f"{args.slot}_{now:%H%M%S_%f}"
    report = Path("D:/Codex/02_正式交付区") / f"V{now:%m%d%H%M}_A股定时分析{args.slot}.md"
    version = 2
    while report.exists():
        report = report.with_name(f"V{now:%m%d%H%M}_A股定时分析{args.slot}_第{version}版.md")
        version += 1
    try:
        result = run_pipeline(run, report, data_root=args.data_root,
            collection_timeout=args.collection_timeout, scan_timeout=args.scan_timeout,
            decision_timeout=args.decision_timeout, slot=args.slot)
    except Exception as exc:
        result = {"status": "pipeline_error", "error": str(exc), "delivery_status": "pending"}
        print(f"研究首选：未生成；研究前三：未生成；执行首选：暂无。运行入口失败：{exc}")
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0 if result["status"] in {"report_ready", "non_trading_day"} and result.get("report_status") != "failed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
