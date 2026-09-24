"""客观数据本地采集入口与请求补数命令行。

采集全市场快照、250 日日线、中性指标、分类映射和审计报告。
输出纯数据交接文件，不包含任何策略分、排名、推荐或交易结论。

流水线各步骤已解耦到 marketbase.pipeline 子包：
  - pipeline.helpers:   通用工具函数
  - pipeline.progress:  进度条渲染
  - pipeline.steps:     流水线各步骤
  - pipeline.quality:   数据质量评估
  - pipeline.output:    产物写入与 manifest
  - pipeline.index_module: 指数数据采集
  - pipeline.industry:  行业聚合
"""

from __future__ import annotations

import argparse
import atexit
import json
import os
import signal
import socket
import subprocess
import sys
import time
import traceback
from collections.abc import Callable, Mapping, Sequence
from datetime import datetime
from pathlib import Path
from typing import IO, cast

import pandas as pd  # pyright: ignore[reportMissingTypeStubs]

from marketbase.classification_collector import collect_classification
from marketbase.daily import fetch_daily_history
from marketbase.daily_collector import DailyCollectionReport
from marketbase.data_request import load_data_request, write_data_response
from marketbase.market_collector import MarketCollectionResult, collect_market_snapshot
from marketbase.minute_collector import collect_requested_data
from marketbase.security_master import collect_security_master
from marketbase.market_breadth import compute_market_breadth, compute_industry_ma_distribution
from marketbase.indicators import compute_rps20

from marketbase.pipeline.helpers import (
    _observed_at,
    _neutral_text,
    _neutralize_output,
    _neutralize_frame,
    _publish_latest,
    _create_run_directory,
    _detect_session_slug,
    _write_json_atomic,
    _write_csv_atomic,
    _json_value,
    _write_workflow_lock,
    _remove_workflow_lock,
    _check_and_clean_stale_lock,
    _unique_codes,
    _try_lock_nonblocking,
    _unlock_file,
    msvcrt,
    fcntl,
)
from marketbase.pipeline.progress import _ts, _clear_progress_line
from marketbase.pipeline.steps import (
    _run_market_collection,
    _run_daily_collection,
    _run_volume_ratio,
    _run_tradability,
    _run_audit_and_classification,
    _run_enrich_classification,
    _run_minute_snapshot,
)
from marketbase.pipeline.output import _write_outputs_and_manifest
from marketbase.intraday_collector import collect_intraday_minutes
from strategies.full_market_t1 import orchestrate_full_market_t1


# ── 模块级 UTF-8 强制 ─────────────────────────────────────────────────
os.environ.setdefault("PYTHONIOENCODING", "utf-8")
try:
    sys.stdout.reconfigure(encoding="utf-8")
except Exception:
    pass
try:
    sys.stderr.reconfigure(encoding="utf-8")
except Exception:
    pass


# ── 主入口 ────────────────────────────────────────────────────────────

_NOTIFY_SENT = False  # 全局标记，确保整个进程只弹一次通知
_VALID_PHASES = {"intraday_1300", "intraday_1400", "intraday_1430", "post_close"}


def _notify_windows(title: str, message: str) -> None:
    """Windows toast notification via PowerShell — 整个进程生命周期内最多弹一次."""
    global _NOTIFY_SENT
    if _NOTIFY_SENT:
        return
    _NOTIFY_SENT = True
    try:
        subprocess.run(
            [
                "powershell", "-NoProfile", "-NoLogo", "-NonInteractive", "-Command",
                f'[Windows.UI.Notifications.ToastNotificationManager, Windows.UI.Notifications, ContentType = WindowsRuntime] > $null;'
                f'$template = [Windows.UI.Notifications.ToastNotificationManager]::GetTemplateContent([Windows.UI.Notifications.ToastTemplateType]::ToastText02);'
                f'$template.GetElementsByTagName("text")[0].AppendChild($template.CreateTextNode("{title}")) > $null;'
                f'$template.GetElementsByTagName("text")[1].AppendChild($template.CreateTextNode("{message}")) > $null;'
                f'$toast = [Windows.UI.Notifications.ToastNotification]::new($template);'
                f'[Windows.UI.Notifications.ToastNotificationManager]::CreateToastNotifier("MarketBase").Show($toast)',
            ],
            creationflags=subprocess.CREATE_NO_WINDOW,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=5,
        )
    except Exception:
        pass  # 通知非关键，静默失败


def run_collection(
    *,
    data_root: str | Path,
    now: datetime | None = None,
    progress: Callable[[str], None] = print,
    providers: Mapping[str, object] | None = None,
    phase: str | None = None,
    force_refresh: bool = False,
    daily_cache_only: bool = False,
    defer_intraday_minutes: bool = False,
) -> dict[str, object]:
    """Collect current market facts and associated daily/cache evidence."""
    root = Path(data_root).expanduser().resolve()
    observed_at = _observed_at(now)
    configured = dict(providers or {})

    # Validate phase
    if phase is not None and phase not in _VALID_PHASES:
        print(f"无效的采集阶段: {phase}，有效值: {', '.join(sorted(_VALID_PHASES))}", flush=True)
        sys.exit(1)

    # --- JSON lock file with PID check and stale cleanup ---
    root.mkdir(parents=True, exist_ok=True)
    lock_path = root / ".workflow.lock"

    if not _check_and_clean_stale_lock(lock_path, threshold_minutes=30):
        # Lock is valid — another instance is running
        print("采集已在运行中", flush=True)
        sys.exit(0)

    # Write new JSON lock
    _write_workflow_lock(lock_path)

    # --- Signal handler and atexit for lock cleanup ---
    def _cleanup_lock() -> None:
        _remove_workflow_lock(lock_path)

    atexit.register(_cleanup_lock)

    def _signal_handler(signum: int, frame: object) -> None:
        _cleanup_lock()
        sys.exit(1)

    signal.signal(signal.SIGINT, _signal_handler)
    signal.signal(signal.SIGTERM, _signal_handler)

    try:
        try:
            result = _run_collection_locked(
                root, observed_at, configured, progress, phase=phase,
                force_refresh=force_refresh, daily_cache_only=daily_cache_only,
                defer_intraday_minutes=defer_intraday_minutes,
            )
            _notify_windows("MarketBase 采集完成", f"运行目录: {result.get('run_dir', 'N/A')}")
            return result
        except Exception as exc:
            _notify_windows("MarketBase 采集失败", "请查看 workflow.log 了解详情")
            # Write run_status.json and failure_reason.json
            _write_error_artifacts(root, observed_at, exc, phase)
            raise
    finally:
        _cleanup_lock()
        atexit.unregister(_cleanup_lock)


def _write_error_artifacts(
    root: Path,
    observed_at: datetime,
    exc: Exception,
    phase: str | None = None,
) -> None:
    """Write run_status.json and failure_reason.json on failure."""
    try:
        session_phase = _detect_session_slug(observed_at, phase)
        # Create run_dir if needed (may not exist if failure happens early)
        try:
            run_dir = _create_run_directory(root, observed_at, phase=session_phase)
        except Exception:
            run_dir = root
            run_dir.mkdir(parents=True, exist_ok=True)

        run_dir.mkdir(parents=True, exist_ok=True)

        _write_json_atomic(
            run_dir / "run_status.json",
            {
                "status": "failed",
                "generated_at": datetime.now().astimezone().isoformat(),
            },
        )

        _write_json_atomic(
            run_dir / "failure_reason.json",
            {
                "error_type": type(exc).__name__,
                "error_message": str(exc),
                "traceback": traceback.format_exc(),
                "timestamp": datetime.now().astimezone().isoformat(),
            },
        )
    except Exception:
        pass  # Error artifact writing is best-effort


def _run_collection_locked(
    root: Path,
    observed_at: datetime,
    configured: dict[str, object],
    _progress: Callable[[str], None],
    phase: str | None = None,
    force_refresh: bool = False,
    daily_cache_only: bool = False,
    defer_intraday_minutes: bool = False,
) -> dict[str, object]:
    """持有文件锁后执行核心采集流程：快照 → 日线 → 指标 → 量比 → 审计 → 分类 → 交接."""
    collection_started_at = datetime.now().astimezone().isoformat()
    session_phase = _detect_session_slug(observed_at, phase)
    run_dir = _create_run_directory(root, observed_at, phase=session_phase)
    log_path = run_dir / "workflow.log"
    stage_timings: dict[str, float] = {}

    def timed(stage: str, func):
        started = time.perf_counter()
        value = func()
        stage_timings[stage] = round(time.perf_counter() - started, 3)
        emit(f"性能计时 {stage}: {stage_timings[stage]:.3f}s")
        return value

    def emit(message: str) -> None:
        _clear_progress_line()
        text = f"{_ts()}  {_neutral_text(message)}"
        # 控制台输出完全非关键：任何 OSError/UnicodeError 都只跳过
        try:
            print(text, flush=True)
        except (OSError, UnicodeError):
            try:
                safe = text.encode("ascii", errors="replace").decode("ascii")
                print(safe, flush=True)
            except (OSError, UnicodeError):
                pass
        # UTF-8 workflow.log 必须继续写入，不受控制台异常影响
        with log_path.open("a", encoding="utf-8", newline="\n") as handle:
            _ = handle.write(text + "\n")

    emit("开始采集")
    cache_root = root / "cache"

    # ① 实时行情快照
    frame, codes, result = timed(
        "market_collection",
        lambda: _run_market_collection(root, observed_at, emit, configured),
    )
    bse_codes = set(frame.loc[frame["market"] == "bj", "code"].tolist()) if "market" in frame.columns else set()

    # ① 快照落盘：静态 market_snapshot.csv 和 data_audit.json 优先写入，确保分钟采集开始前落盘
    _write_csv_atomic(run_dir / "market_snapshot.csv", frame)
    _write_json_atomic(
        run_dir / "data_audit.json",
        {
            "schema_version": 1,
            "quality_status": "data_ready_static_only",
            "quality_reason_codes": [],
            "trade_date": observed_at.date().isoformat(),
            "session_phase": session_phase,
            "observed_at": observed_at.isoformat(),
            "coverage_gaps": _json_value(result.audit.get("coverage_gaps", [])),
            "duplicate_count": int(result.audit.get("duplicate_code_count", 0)),
            "provider_errors": _json_value(result.audit.get("provider_errors", [])),
            "field_coverage": _json_value(result.audit.get("field_coverage", {})),
            "market": _json_value(result.audit),
            "generated_at": observed_at.isoformat(),
            "collection_started_at": collection_started_at,
        },
    )
    emit("market_snapshot.csv and data_audit.json written (static snapshot)")

    # ①.5 完整 1 分钟 OHLCV 采集（盘中下午时段）—— 必须在分钟快照之前，确保分钟事实使用本次新采集的完整 parquet
    if defer_intraday_minutes:
        intraday_minutes_audit, intraday_minutes_path = None, None
        stage_timings["intraday_minutes_collection"] = 0.0
        emit("intraday OHLCV deferred until screened candidates are known")
    else:
        intraday_minutes_audit, intraday_minutes_path = timed(
            "intraday_minutes_collection",
            lambda: _run_intraday_minutes_collection(
                codes, cache_root, run_dir, observed_at, emit, session_phase
            ),
        )
    # ①.6 分钟快照追加与 VWAP 计算（优先读取 intraday_1m.parquet）
    if session_phase == "lunch_break":
        minute_audit = {
            "status": "not_requested",
            "reason": "session_not_tradable",
        }
        # 午休时段：静态快照不可交易，覆盖 quality_status
        _write_json_atomic(
            run_dir / "data_audit.json",
            {
                "schema_version": 1,
                "quality_status": "data_not_ready",
                "quality_reason_codes": ["session_not_tradable"],
                "trade_date": observed_at.date().isoformat(),
                "session_phase": session_phase,
                "observed_at": observed_at.isoformat(),
                "coverage_gaps": _json_value(result.audit.get("coverage_gaps", [])),
                "duplicate_count": int(result.audit.get("duplicate_code_count", 0)),
                "provider_errors": _json_value(result.audit.get("provider_errors", [])),
                "field_coverage": _json_value(result.audit.get("field_coverage", {})),
                "market": _json_value(result.audit),
                "generated_at": observed_at.isoformat(),
                "collection_started_at": collection_started_at,
            },
        )
        emit("minute snapshot skipped (lunch break)")
    else:
        minute_audit = timed(
            "minute_snapshot",
            lambda: _run_minute_snapshot(
                frame, cache_root, observed_at, emit, all_codes=codes,
                intraday_minutes_audit=intraday_minutes_audit,
                intraday_minutes_path=intraday_minutes_path,
            ),
        )
    # ② 日线历史与指标计算
    indicators_df, daily_report = timed(
        "daily_collection",
        lambda: _run_daily_collection(
            codes, cache_root, observed_at, emit, configured,
            bse_codes=bse_codes, force_refresh=force_refresh,
            cache_only=daily_cache_only,
        ),
    )
    # ③ 量比实时计算
    frame = timed(
        "volume_ratio",
        lambda: _run_volume_ratio(frame, cache_root, observed_at, emit),
    )
    # ③.5 交易可执行性标注
    frame = timed("tradability", lambda: _run_tradability(frame, root, emit))
    # ④ 审计与分类
    market_audit, classification, classification_audit = timed(
        "audit_and_classification",
        lambda: _run_audit_and_classification(
            frame, observed_at, result, root, configured, phase=phase
        ),
    )
    # ④.5 行业/概念字段补充
    frame = timed(
        "enrich_classification",
        lambda: _run_enrich_classification(frame, classification, emit),
    )
    emit("采集完成")

    # --- 市场广度汇总 ---
    breadth = compute_market_breadth(frame)
    _write_json_atomic(run_dir / "market_breadth.json", breadth)
    full_market = cast(dict[str, int], breadth.get("full_market", {}))
    emit(f"市场广度: 涨{full_market.get('advance_count', 0)} "
         + f"跌{full_market.get('decline_count', 0)} "
         + f"平{full_market.get('unchanged_count', 0)}")

    # --- 行业MA分布 ---
    ind_ma = compute_industry_ma_distribution(frame, indicators_df)
    _write_json_atomic(run_dir / "industry_ma_distribution.json", ind_ma)
    emit(f"行业MA分布: {len(ind_ma)} 行业")

    summary = _write_outputs_and_manifest(
        run_dir, root, observed_at, frame, indicators_df, classification,
        market_audit, classification_audit, result, daily_report, codes,
        minute_audit, collection_started_at, emit, cache_root, phase=phase,
        intraday_minutes_audit=intraday_minutes_audit,
        intraday_minutes_path=intraday_minutes_path,
    )
    _write_json_atomic(
        run_dir / "performance_timings.json",
        {
            "schema_version": 1,
            "generated_at": datetime.now().astimezone().isoformat(),
            "stages_seconds": stage_timings,
            "total_seconds": round(sum(stage_timings.values()), 3),
        },
    )
    # 写入运行状态（成功路径，与失败路径对齐）
    _write_json_atomic(
        run_dir / "run_status.json",
        {
            "status": "success",
            "quality_status": summary.get("quality_status"),
            "generated_at": datetime.now().astimezone().isoformat(),
            "trade_date": summary.get("trade_date"),
        },
    )
    return summary


def _run_intraday_minutes_collection(
    codes: list[str],
    cache_root: Path,
    run_dir: Path,
    observed_at: datetime,
    emit: Callable[[str], None],
    session_phase: str,
) -> tuple[dict[str, object] | None, str | None]:
    """Collect full 1-minute OHLCV data for all stocks during afternoon session.

    Only runs during intraday afternoon phases (intraday_1300, intraday_1400, intraday_1430).
    Writes to cache_root/intraday_1m.parquet and publishes the run artifact as
    intraday_minutes.parquet.
    Returns (audit, copied_path).
    """
    # 仅盘中时段执行，收盘后跳过
    if not session_phase.startswith("intraday"):
        emit("intraday OHLCV: skipped (not intraday session)")
        return None, None

    try:
        target_date = observed_at.astimezone().date().isoformat()
        # intraday_1300: 使用 09:30 起始，获取完整上午+下午数据
        # intraday_1400: 使用 13:00 起始，仅获取下午数据
        if session_phase == "intraday_1300":
            start_time = "09:30"
        elif session_phase == "intraday_1400":
            start_time = "13:00"
        else:
            start_time = "13:00"
        output_path = cache_root / "intraday_1m.parquet"
        audit = collect_intraday_minutes(
            codes,
            output_path,
            target_date=target_date,
            start_time=start_time,
            batch_size=30,
            batch_interval=0.3,
            max_workers=8,
            resume=False,
            observed_at=observed_at,
            progress=emit,
            session_phase=session_phase,
        )
        emit(f"intraday OHLCV: {audit.get('actual_minutes', 0)}min x {audit.get('codes_with_data', 0)}stocks")
        if not audit.get("codes_with_data"):
            return {**audit, "status": "failed", "error": "No current-round minute rows; old shared file was not published"}, None
        # 复制到 run_dir
        import shutil
        dest_path = run_dir / "intraday_minutes.parquet"
        shutil.copy2(str(output_path), str(dest_path))
        emit("intraday OHLCV copied to run_dir")
        return audit, str(dest_path)
    except Exception as exc:
        emit(f"intraday OHLCV failed: {_neutral_text(str(exc) or type(exc).__name__)}")
        return {"status": "failed", "error": str(exc)}, None


def fulfill_request(
    *,
    request_path: str | Path,
    response_path: str | Path,
    data_root: str | Path,
    now: datetime | None = None,
    providers: Mapping[str, object] | None = None,
) -> dict[str, object]:
    """Fulfill one validated request using only the daily cache and request scopes."""
    observed_at = _observed_at(now)
    request = load_data_request(request_path, today=observed_at.date())
    configured = dict(providers or {})
    collection_args: dict[str, object] = {
        "daily_cache_root": Path(data_root).expanduser().resolve() / "cache" / "daily",
        "daily_fetcher": configured.get("daily_fetcher", fetch_daily_history),
        "now": observed_at,
    }
    if "minute_fetcher" in configured:
        collection_args["minute_fetcher"] = configured["minute_fetcher"]
    payload = collect_requested_data(request, **collection_args)  # pyright: ignore[reportArgumentType]
    _ = write_data_response(response_path, payload)
    return payload


def format_decision_result(decision: Mapping) -> str:
    """Render the decision itself so CLI completion cannot hide research results."""
    def shown(value: object) -> str:
        return "缺失" if value is None else str(value)

    def price_range(value: object) -> str:
        item = value if isinstance(value, Mapping) else {}
        low, high = item.get("low"), item.get("high")
        return f"{low}-{high}" if low is not None and high is not None else "缺失"

    rows = decision.get("research_choices", [])
    plan_bundle = decision.get("plan_bundle")
    plan_bundle = plan_bundle if isinstance(plan_bundle, Mapping) else {}
    plans = [plan for plan in plan_bundle.get("plans", []) if isinstance(plan, Mapping)]
    plan_by_code = {str(plan.get("code", "")).zfill(6): plan for plan in plans}
    first = next((r for r in rows if r.get("code") == decision.get("research_first_choice")), None)
    first_text = f"{first['name']}（{first['code']}）" if first else "无；本轮未生成合格研究对象"
    if not first and decision.get("research_status") == "blocked_daily_date":
        first_text = "未生成；候选日线日期全部不合格，本轮无法成立研究排序"
    if not first and decision.get("research_status") == "data_not_ready":
        first_text = "未生成；基础数据不完整，不能判断是否存在合格研究对象"
    executable = decision.get("only_choose_one")
    entry_text = str(executable) if executable else "无"
    lines = ["## 本轮分析结果", "", f"当前可开仓：{entry_text}",
             f"执行首选：{executable or '无，当前不新开仓'}",
             f"研究首选：{first_text}",
             f"研究前三：{'见下表，最多三只' if rows else '未生成'}", "",
             f"数据时点：{decision.get('observed_at', '未知')}；决策时点：{decision.get('decision_at', '未知')}。",
             "", "### 研究观察榜（不可据此直接买入）", "",
             "|研究排名|股票|快扫旧价→刷新价|刷新时间/来源|日线日期|机会分|执行分|研究收益风险比|刷新价执行收益风险比|预埋参考区|确认/禁追|buyable/阻碍|",
             "|---|---|---:|---|---|---:|---:|---:|---|---|---|---|"]
    reasons = {"minute_missing": "缺分钟", "vwap_missing": "缺VWAP",
               "execution_score_data_missing": "执行数据不足", "stale_snapshot": "快照过期",
               "closed_session": "已收盘", "global_data_not_ready": "执行证据未就绪",
               "circ_mv_missing": "缺流通市值", "industry_sync_missing": "行业同步证据缺失",
               "market_veto": "大盘否决", "market_breadth_below_threshold": "市场广度未达标",
               "execution_score_below_threshold": "执行分低于68",
               "minute_confirmation_pending": "分钟确认待完成",
               "buy_zone_not_ready": "买区条件未达",
               "fee_adjusted_rr_below_threshold": "研究收益风险比低于1.5",
               "execution_fee_adjusted_rr_below_threshold": "刷新价费后收益风险比低于1.5",
               "non_positive_net_reward": "刷新价费后净收益非正"}
    blockers = []
    market = decision.get("market")
    market = market if isinstance(market, Mapping) else {}
    daily_issue = market.get("daily_date_issue")
    daily_issue = daily_issue if isinstance(daily_issue, Mapping) else {}
    if daily_issue:
        actual = "、".join(f"{date}×{count}" for date, count in daily_issue.get("actual_date_counts", {}).items()) or "无日期记录"
        blockers.append(
            f"候选日线日期不合格：期望{daily_issue.get('expected_date', '未知')}，实际{actual}；"
            f"{daily_issue.get('invalid_count', 0)}/{daily_issue.get('evaluated_count', 0)}只被剔除，本轮不生成研究排序；"
            "属证据失败，不等于策略筛选后无机会"
        )
    if decision.get("research_status") == "data_not_ready":
        blockers.append("基础数据未通过研究就绪校验")
    if decision.get("execution_status") == "stale_snapshot":
        time_issues = decision.get("snapshot_time_issues")
        time_issues = time_issues if isinstance(time_issues, Mapping) else {}
        stale_inputs = time_issues.get("quote_stale") or []
        future_inputs = time_issues.get("quote_time_in_future") or []
        missing_inputs = time_issues.get("quote_time_missing") or []
        if any(isinstance(item, Mapping) for item in future_inputs):
            future_text = "、".join(
                f"{item.get('source')}报价{item.get('observed_at')}领先决策{abs(float(item.get('age_seconds', 0))):.1f}秒"
                for item in future_inputs if isinstance(item, Mapping))
            blockers.append(f"报价时间戳领先（非超时）：{future_text}；时间语义未核实前不作为有效执行报价")
        if any(isinstance(item, Mapping) for item in stale_inputs):
            stale_text = "、".join(
                f"{item.get('source')}报价年龄{item.get('age_seconds')}秒"
                for item in stale_inputs if isinstance(item, Mapping))
            blockers.append(f"输入快照超过120秒：{stale_text}")
        if missing_inputs:
            blockers.append(f"快照时间缺失或无法解析：{'、'.join(str(item) for item in missing_inputs)}")
        if not (stale_inputs or future_inputs or missing_inputs):
            blockers.append(f"输入快照时间校验未通过；最老快照年龄{decision.get('snapshot_age_seconds', '未知')}秒")
    if decision.get("execution_status") == "closed_session":
        blockers.append("已收盘，仅供下一交易日核验")
    if decision.get("execution_status") in {"stale_snapshot", "data_insufficient", "blocked"}:
        blockers.append("本轮未取得可执行结论，不等于策略已证明没有买入机会")
    if decision.get("prior_plan_review_status") == "missing":
        blockers.append(f"未找到同日{decision.get('prior_plan_slot', '此前')}冻结计划，本轮当前计划仍独立校验")
    if decision.get("prior_plan_review_status") == "reviewed_empty":
        blockers.append(
            f"已定位同日{decision.get('prior_plan_slot', '此前')}计划文件，但其中无冻结对象可复核，不伪造逐只复核结论"
        )
    if blockers:
        lines[5:5] = ["具体阻碍：" + "；".join(blockers), ""]
    minutes_outcome = decision.get("candidate_minutes")
    minutes_outcome = minutes_outcome if isinstance(minutes_outcome, Mapping) else {}
    refresh_rows = minutes_outcome.get("price_refresh", {})
    refresh_rows = refresh_rows if isinstance(refresh_rows, Mapping) else {}
    execution_rr = {
        str(item.get("code", "")).zfill(6): item
        for item in refresh_rows.get("per_stock", []) if isinstance(item, Mapping)
    }
    if minutes_outcome:
        minute_status = str(minutes_outcome.get("status", "未知"))
        refresh = minutes_outcome.get("price_refresh")
        refresh = refresh if isinstance(refresh, Mapping) else {}
        detail = (f"刷新价更新{len(refresh.get('updated_codes', []))}只、缺失{len(refresh.get('missing_codes', []))}只"
                  if refresh else str(minutes_outcome.get("reason", minutes_outcome.get("error", "")) or "无刷新价"))
        lines[6:6] = [f"候选分钟补采：{minute_status}（{detail}）。", ""]
    for r in rows:
        score = r.get("execution_score")
        frozen_plan = plan_by_code.get(str(r.get("code", "")).zfill(6), {})
        reference = r.get("research_reference")
        reference = reference if isinstance(reference, Mapping) else {}
        frozen_zone = frozen_plan.get("buy_zone")
        frozen_zone = frozen_zone if isinstance(frozen_zone, Mapping) else {}
        buy_low = frozen_zone.get("low", reference.get("buy_low", r.get("buy_low")))
        buy_high = frozen_zone.get("high", reference.get("buy_high", r.get("buy_high")))
        planned_zone = (
            f"{buy_low}-{buy_high}（仅研究参考）"
            if buy_low is not None and buy_high is not None
            else "待生成"
        )
        confirm = (frozen_plan.get("confirmation_price") or r.get("confirm_price")
                   or r.get("confirmation_price"))
        chase = (frozen_plan.get("no_chase_price") or reference.get("no_chase_price") or r.get("chase_line")
                 or r.get("no_chase_price"))
        confirm_text = f"确认 {confirm if confirm is not None else '待核验'}; 禁追 {chase}" if confirm is not None or chase is not None else "分钟确认后再定"
        scan_price = r.get("scan_price")
        price_display = f"{scan_price}→{r.get('price')}" if scan_price is not None else str(r.get("price"))
        price_evidence = f"{r.get('price_observed_at', '缺失')} / {r.get('price_source', '快照')}"
        refreshed = execution_rr.get(str(r.get("code", "")).zfill(6), {})
        rr = refreshed.get("execution_fee_adjusted_rr")
        rr_text = shown(rr) if rr is not None else shown(refreshed.get("execution_fee_adjusted_rr_reason"))
        why_parts = [reasons.get(code, code) for code in r.get("reason_codes", [])]
        if r.get("buyable") is not True:
            if isinstance(score, (int, float)) and score < 68:
                why_parts.append("执行分低于68")
            if isinstance(r.get("price"), (int, float)) and isinstance(buy_high, (int, float)) and r["price"] > buy_high:
                why_parts.append("当前价高于参考买区")
            if frozen_plan and frozen_plan.get("confirmation_price") is None:
                why_parts.append("确认价未生成")
            if isinstance(rr, (int, float)) and rr < 1.5:
                why_parts.append("刷新价费后收益风险比低于1.5")
            elif refreshed.get("execution_fee_adjusted_rr_reason"):
                reason = str(refreshed["execution_fee_adjusted_rr_reason"])
                why_parts.append(reasons.get(reason, reason))
        why = "、".join(dict.fromkeys(why_parts)) or r.get("execution_status", "待核验")
        lines.append(
            f"|{r.get('rank')}|{r.get('name')}（{r.get('code')}）|{price_display}|{price_evidence}|"
            f"{shown(r.get('daily_reference_date'))}|{r.get('opportunity_score')}|{shown(score)}|"
            f"{shown(r.get('fee_adjusted_rr'))}|{rr_text}|{planned_zone}|{confirm_text}|"
            f"buyable={str(r.get('buyable') is True).lower()}；{why}|"
        )
    if plans:
        lines.extend([
            "", f"### 版本化条件计划（plan_status={decision.get('plan_status', plan_bundle.get('plan_status', '未知'))}）", "",
            "以下价格均直接来自本轮保存的版本化计划；参考买区不等于可直接挂单。",
            "", "|计划编号|首次发布时间|股票与快照|参考买区|确认条件/确认价|禁追线|保护位|第一目标区/来源|第二目标区/来源|有效期|当前状态/buyable|失效条件/校验/缺口|",
            "|---|---|---|---|---|---:|---:|---|---|---|---|---|",
        ])

        for plan in plans:
            confirm = plan.get("confirmation_price")
            confirm_text = (
                f"{plan.get('confirmation_condition', '完整分钟门禁确认')}；确认价 {confirm}"
                if confirm is not None else plan.get("confirmation_condition", "尚无可核验确认价")
            )
            invalidation = "、".join(str(value) for value in plan.get("invalidation_conditions", [])) or "缺失"
            missing = "、".join(str(value) for value in plan.get("missing_fields", []))
            if missing:
                invalidation += f"；缺口：{missing}"
            errors = plan.get("validation_errors", [])
            invalidation += f"；validation_errors={errors}"
            if errors:
                invalidation += "；结构错误：" + "、".join(errors)
            if plan.get("target_rule_version") == "nearest_resistance_v1":
                invalidation += "；第二目标仅突破第一压力后观察，不承诺达到"
            invalidation += "；参考买区以计划标注的模型及来源为准，触价不等于可买；若反弹走弱，不以等待第二目标代替退出评估"
            state = ("计划无效" if errors else "当前可以买" if plan.get("currently_buyable") is True
                     else f"{plan.get('publication_state', '等待确认')}（当前不可买）")
            stock = f"{plan.get('name')}（{plan.get('code')}）@{plan.get('snapshot_price')} / {plan.get('snapshot_time')}"
            lines.append(
                f"|{plan.get('plan_id')}|{plan.get('first_published_at')}|{stock}|{price_range(plan.get('buy_zone'))}|"
                f"{confirm_text}|{plan.get('no_chase_price', '缺失')}|{plan.get('protection_price', '缺失')}|"
                f"{price_range(plan.get('target_1'))} / {shown(plan.get('target_1_source'))}|"
                f"{price_range(plan.get('target_2'))} / {shown(plan.get('target_2_source'))}|"
                f"{plan.get('valid_until', '缺失')}|{state}；buyable={str(plan.get('currently_buyable') is True).lower()}|{invalidation}|"
            )
    reviews = [review for review in decision.get("prior_plan_reviews", []) if isinstance(review, Mapping)]
    if reviews:
        current_by_code = {str(plan.get("code", "")).zfill(6): plan for plan in plans}
        def review_slot(review: Mapping) -> str:
            frozen = review.get("frozen_plan")
            slot = frozen.get("slot") if isinstance(frozen, Mapping) else None
            return str(slot or str(review.get("plan_id", "")).split("-")[3]) if review.get("plan_id") else "此前"

        slot_order: list[str] = []
        for review in reviews:
            slot = review_slot(review)
            if slot not in slot_order:
                slot_order.append(slot)
        slot_order.sort(key=lambda slot: (slot != "1130", slot))
        for slot in slot_order:
            lines.extend(["", f"### {slot[:2]}:{slot[2:]}冻结计划逐只复核" if slot.isdigit() and len(slot) == 4
                          else f"### {slot}冻结计划逐只复核", ""])
            for review in reviews:
                frozen = review.get("frozen_plan")
                frozen = frozen if isinstance(frozen, Mapping) else {}
                if review_slot(review) != slot:
                    continue
                code = str(review.get("code", "")).zfill(6)
                current = current_by_code.get(code)
                current = current if isinstance(current, Mapping) else {}
                evidence = review.get("evidence_range")
                evidence = evidence if isinstance(evidence, Mapping) else {}
                price = (f"{shown(review.get('current_price'))} / {shown(review.get('current_price_as_of'))} / "
                         f"{shown(review.get('current_price_source'))}")
                old_targets = (f"{price_range(frozen.get('target_1'))} / {shown(frozen.get('target_1_source'))}；"
                               f"{price_range(frozen.get('target_2'))} / {shown(frozen.get('target_2_source'))}")
                new_targets = (f"{price_range(current.get('target_1'))} / {shown(current.get('target_1_source'))}；"
                               f"{price_range(current.get('target_2'))} / {shown(current.get('target_2_source'))}")
                source_age = review.get("source_snapshot_age_seconds")
                source_issue = ("；报价过期" if isinstance(source_age, (int, float)) and source_age > 120
                                else "；时间戳领先/异常" if isinstance(source_age, (int, float)) and source_age < -30
                                else "")
                lines.extend([
                    f"- {review.get('name')}（{code}）：{review.get('plan_id')} → {current.get('plan_id', '本轮未生成新计划')}；"
                    f"{review.get('rank_change')}，机会分 {shown(review.get('original_opportunity_score'))}→{shown(review.get('current_opportunity_score'))}，"
                    f"执行分 {shown(review.get('original_execution_score'))}→{shown(review.get('current_execution_score'))}；"
                    f"结论：{shown(review.get('review_status'))}，buyable={str(review.get('currently_buyable') is True).lower()}。",
                    f"  原计划：首次发布 {shown(frozen.get('first_published_at'))}；快照 {shown(frozen.get('snapshot_price'))} / {shown(frozen.get('snapshot_time'))}；"
                    f"买区 {price_range(frozen.get('buy_zone'))}，确认 {shown(frozen.get('confirmation_price'))}（{shown(frozen.get('confirmation_condition'))}），"
                    f"禁追 {shown(frozen.get('no_chase_price'))}，保护 {shown(frozen.get('protection_price'))}；"
                    f"目标一/二 {old_targets}；有效期 {shown(frozen.get('valid_until'))}。",
                    (f"  原轮状态：{shown(review.get('source_execution_status'))}；决策 {shown(review.get('source_decision_at'))}，"
                     f"报价观测 {shown(review.get('source_observed_at'))}，报价年龄 {shown(source_age)}秒{source_issue}。"
                     if review.get("source_execution_status") is not None else "  原轮状态：未生成或未保存。"),
                    f"  本轮：刷新价 {price}；新买区 {price_range(current.get('buy_zone'))}，禁追 {shown(current.get('no_chase_price'))}，"
                    f"保护 {shown(current.get('protection_price'))}；目标一/二 {new_targets}；"
                    f"确认 {shown(current.get('confirmation_price'))}；新计划有效期 {shown(current.get('valid_until'))}。",
                    f"  分钟证据：{shown(evidence.get('start'))}–{shown(evidence.get('end'))}，{shown(evidence.get('bars'))}根；"
                    f"首次进入原买区 {shown(review.get('touched_at'))}，越过原禁追线 {shown(review.get('no_chase_breached_at'))}，"
                    f"确认价触及 {shown(review.get('confirmation_price_touched_at'))}；原因：{shown(review.get('review_reason'))}。",
                ])
    lines.extend(["", "研究排序不等于买入建议；快照过期时仅供原时点研究。",
                  f"research_status={decision.get('research_status', '未生成')}；execution_status={decision.get('execution_status', '未生成')}；"
                  f"pipeline_status={decision.get('pipeline_status', '未生成')}；plan_status={decision.get('plan_status', plan_bundle.get('plan_status', '未生成'))}；"
                  f"only_choose_one={decision.get('only_choose_one') or 'null'}。",
                  f"最近完整日线参考日：{shown((market.get('previous_trading_date')))}；"
                  f"报价年龄：{shown(decision.get('snapshot_age_seconds'))}秒。"])
    lines.append(f"策略版本：{decision.get('strategy_version', '未标注')}；入场及退出以冻结计划为准。")
    for frozen in plan_bundle.get("plans", []):
        if frozen.get("strategy_version") == "9.0.0":
            contract = frozen.get("exit_contract", {})
            lines.append(f"入场模型：{frozen.get('name')} {frozen.get('entry_mode')}；确认来源 {frozen.get('confirmation_price_source')}；次一交易日退出复核 {contract.get('time_exit_at')}（仅实际成交后适用）。")
    if decision.get("next_session_review"):
        from marketbase.next_session_review import render_exit_review
        lines.extend(render_exit_review(decision["next_session_review"]))
    return "\n".join(lines)


def main(argv: Sequence[str] | None = None) -> int:
    """命令行入口：默认全量采集，也支持 collect-classify / refresh-master / fulfill-request 子命令."""
    parser = argparse.ArgumentParser(description="MarketBase 客观数据入口")
    _ = parser.add_argument("--data-root", type=Path)
    _ = parser.add_argument("--phase", type=str, default=None,
                        choices=["intraday_1300", "intraday_1400", "intraday_1430", "post_close"],
                        help="采集阶段: 留空则根据观测时间自动判定")
    _ = parser.add_argument("--force-refresh", action="store_true", default=False,
                        help="强制重新拉取日线数据，忽略缓存")
    _ = parser.add_argument("--daily-cache-only", action="store_true", default=False,
                        help="日线只读现有缓存，不访问日线网络接口；缺失或过期由质量审计如实降级")
    _ = parser.add_argument("--defer-intraday-minutes", action="store_true", default=False,
                        help="先完成全市场筛选，随后仅由定时管道采集候选分钟线")
    subcommands = parser.add_subparsers(dest="command")
    collect_parser = subcommands.add_parser("collect")
    _ = collect_parser.add_argument("--handoff-output", type=Path)
    request_parser = subcommands.add_parser("fulfill-request")
    _ = request_parser.add_argument("--request", type=Path)
    _ = request_parser.add_argument("--response", type=Path)
    classify_parser = subcommands.add_parser("collect-classify")
    _ = classify_parser.add_argument("--output", type=Path)
    master_parser = subcommands.add_parser("refresh-master")
    _ = master_parser.add_argument("--output", type=Path)
    t1_parser = subcommands.add_parser("t1-analyze")
    _ = t1_parser.add_argument("--watchlist", type=Path)
    _ = t1_parser.add_argument("--output", type=Path)
    _ = t1_parser.add_argument("--v2", action="store_true", help="使用 V2 策略全生命周期模块")
    t1_snap_parser = subcommands.add_parser("build-t1-snapshot")
    _ = t1_snap_parser.add_argument("--watchlist", type=Path)
    _ = t1_snap_parser.add_argument("--output", type=Path)
    _ = t1_snap_parser.add_argument("--v2", action="store_true", help="使用 V2 策略全生命周期模块")
    full_market_t1_parser = subcommands.add_parser("full-market-t1")
    _ = full_market_t1_parser.add_argument("--candidate-union", type=Path, required=True)
    _ = full_market_t1_parser.add_argument("--decision-at", type=str, required=True)
    _ = full_market_t1_parser.add_argument("--output", type=Path, required=True)
    _ = full_market_t1_parser.add_argument("--handoff", type=Path, help="固定本轮客观交接文件，避免共享 latest 串轮")
    arguments = parser.parse_args(argv)
    default_root = Path(__file__).resolve().parent / "data" / "daily_runs"

    try:
        if arguments.command == "collect-classify":
            root = arguments.data_root or default_root
            output = arguments.output or root / "classification_source.csv"
            df = collect_classification(output)
            print(f"分类数据采集完成: {len(df)} 行, {df['industry'].nunique()} 行业")
            return 0
        if arguments.command == "refresh-master":
            root = arguments.data_root or default_root
            output = arguments.output or root / "cache" / "security_master.csv"
            df = collect_security_master(output)
            print(f"证券主表刷新完成: {len(df)} 只股票, {df['market'].nunique()} 市场")
            return 0
        if arguments.command == "fulfill-request":
            root = arguments.data_root or default_root
            _ = fulfill_request(
                request_path=arguments.request or root / "codex_data_request.json",
                response_path=arguments.response or root / "codex_data_response.json",
                data_root=root,
            )
            print("客观数据请求补数完成")
            return 0
        if arguments.command == "t1-analyze":
            from strategies.t1_snapshot import build_t1_snapshot, build_t1_snapshot_v2
            from strategies.t1_analysis import run_analysis
            root = arguments.data_root or default_root
            use_v2 = getattr(arguments, "v2", False)
            if use_v2:
                result = build_t1_snapshot_v2(
                    data_root=root,
                    watchlist_path=arguments.watchlist,
                    output_path=arguments.output,
                )
            else:
                result = build_t1_snapshot(
                    data_root=root,
                    watchlist_path=arguments.watchlist,
                    output_path=arguments.output,
                )
            if result != 0:
                return result
            return run_analysis(
                data_root=root,
                input_path=arguments.output,
                output_path=None,
                use_v2=use_v2,
            )
        if arguments.command == "build-t1-snapshot":
            from strategies.t1_snapshot import build_t1_snapshot, build_t1_snapshot_v2
            root = arguments.data_root or default_root
            use_v2 = getattr(arguments, "v2", False)
            if use_v2:
                return build_t1_snapshot_v2(
                    data_root=root,
                    watchlist_path=arguments.watchlist,
                    output_path=arguments.output,
                )
            else:
                return build_t1_snapshot(
                    data_root=root,
                    watchlist_path=arguments.watchlist,
                    output_path=arguments.output,
                )
        if arguments.command == "full-market-t1":
            root = arguments.data_root or default_root
            decision = orchestrate_full_market_t1(
                data_root=root,
                candidate_union_path=arguments.candidate_union,
                decision_at=datetime.fromisoformat(arguments.decision_at),
                output_path=arguments.output,
                **({"handoff_path": arguments.handoff} if arguments.handoff is not None else {}),
            )
            print(
                "全市场T1决策完成: "
                + f"executable={decision['summary']['executable']} "
                + f"shadow={decision['summary']['shadow_count']}"
            )
            result_text = format_decision_result(decision)
            result_path = arguments.output.with_name(arguments.output.stem + "_结果正文.md")
            result_path.write_text(result_text, encoding="utf-8")
            print("\n结果正文开始\n" + result_text + "\n结果正文结束")
            print(f"结果正文文件：{result_path}")
            return 0
        collection_options: dict[str, object] = {
            "data_root": getattr(arguments, "data_root", None) or default_root,
            "phase": getattr(arguments, "phase", None),
            "force_refresh": getattr(arguments, "force_refresh", False),
            "daily_cache_only": getattr(arguments, "daily_cache_only", False),
        }
        if getattr(arguments, "defer_intraday_minutes", False):
            collection_options["defer_intraday_minutes"] = True
        summary = run_collection(**collection_options)
        handoff_output = getattr(arguments, "handoff_output", None)
        if handoff_output is not None:
            handoff = json.loads(Path(summary["latest_input_path"]).read_text(encoding="utf-8"))
            if (Path(handoff["run_dir"]).resolve() != Path(summary["run_dir"]).resolve()
                    or handoff["generated_at"] != summary["generated_at"]):
                raise ValueError("handoff belongs to another collection round")
            _write_json_atomic(handoff_output, handoff)
        print(
            "客观数据采集完成: "
            + f"市场行数={summary['market_rows']} "
            + f"日线成功={summary['daily_success']} 日线失败={summary['daily_failure']}"
        )
        return 0
    except Exception as exc:  # noqa: BLE001 - command boundary prints one neutral failure.
        print(f"数据采集错误: {_neutral_text(str(exc) or type(exc).__name__)}")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
