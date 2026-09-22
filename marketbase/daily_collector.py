"""支持断点续跑的全市场日线历史采集."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from datetime import datetime
import hashlib
import json
from pathlib import Path
import threading
import time
from typing import Any
from uuid import uuid4

import pandas as pd

from marketbase.daily import fetch_daily_history
from marketbase.indicators import compute_daily_indicators
from marketbase.shared_utils import (
    _atomic_replace,
    _atomic_write_json,
    _ensure_dir,
    _neutral_error,
)

_SCHEMA_VERSION = 1
# 断点独立于日线缓存条目升版：新增 settled_date 字段后，旧断点因schema不符被整体废弃。
_CHECKPOINT_SCHEMA_VERSION = 2
_CHECKPOINT_FIELDS = {
    "schema_version",
    "trading_date",
    "settled_date",
    "requested_lookback",
    "total_codes",
    "completed_codes",
    "failed_codes",
    "updated_at",
}
_DAILY_COLUMNS = ("date", "open", "high", "low", "close", "volume", "amount")
_MIN_INDICATOR_ROWS = 50  # 指标计算所需最少历史行数
_MARKET_CLOSE_HOUR = 15  # A 股收盘时间 15:00 北京时间
_INDICATOR_FORMULA_VERSION = "settled-v1:" + hashlib.sha256(
    Path(__file__).with_name("indicators.py").read_bytes()
).hexdigest()


def _is_daily_cache_fresh(latest_date: str, observed_at: datetime) -> bool:
    """Match the last settled trading day, including weekends and long holidays."""
    from datetime import timezone, timedelta

    try:
        latest = datetime.strptime(latest_date, "%Y-%m-%d").date()
    except ValueError:
        return False
    return latest == _settled_trading_day(observed_at)


def _settled_trading_day(observed_at: datetime):
    from datetime import timezone, timedelta
    local = observed_at.astimezone(timezone(timedelta(hours=8)))
    from marketbase.trade_calendar import latest_trading_day
    cutoff = local.date() if local.hour >= _MARKET_CLOSE_HOUR else local.date() - timedelta(days=1)
    return latest_trading_day(cutoff)


def _exclude_unsettled_current_day_bar(frame: pd.DataFrame, observed_at: datetime) -> pd.DataFrame:
    """Keep intraday strategy inputs anchored to the last settled daily bar.

    Some providers expose a mutable current-day bar before the 15:00 close.
    That bar must not enter the T-1 cache, indicators, or quality audit.
    """
    from datetime import timedelta, timezone
    from marketbase.trade_calendar import is_trading_day

    local = observed_at.astimezone(timezone(timedelta(hours=8)))
    if local.hour >= _MARKET_CLOSE_HOUR or not is_trading_day(local):
        return frame
    dates = pd.to_datetime(frame["date"], errors="coerce")
    return frame.loc[dates.dt.date < local.date()].reset_index(drop=True)


_COLUMN_ALIASES = {
    "date": ("date", "日期", "交易日期", "trade_date", "day"),
    "open": ("open", "开盘"),
    "high": ("high", "最高"),
    "low": ("low", "最低"),
    "close": ("close", "收盘"),
    "volume": ("volume", "vol", "成交量"),
    "amount": ("amount", "成交额"),
}


@dataclass(frozen=True)
class DailyProgressEvent:
    completed: int
    total: int
    success_count: int
    cache_hit_count: int
    failure_count: int
    current_code: str
    current_source: str
    wall_time: str
    elapsed_seconds: float
    rate_per_minute: float
    eta_seconds: float | None
    last_error: str


@dataclass(frozen=True)
class DailyCollectionReport:
    trading_date: str
    total_count: int
    success_count: int
    cache_hit_count: int
    failure_count: int
    pending_count: int
    source_counts: dict[str, int]
    errors: dict[str, str]
    started_at: str
    finished_at: str
    elapsed_seconds: float
    checkpoint_path: Path
    cache_root: Path
    indicators: list[dict[str, object]]
    latest_date_distribution: dict[str, int]
    latest_date_by_code: dict[str, str]
    short_history: list[dict[str, object]]
    invalid_or_missing_cache: list[dict[str, str]]
    indicator_insufficient: list[dict[str, object]]


@dataclass(frozen=True)
class _FetchResult:
    code: str
    source: str
    error: str
    indicators: dict[str, object] | None
    actual_rows: int
    latest_date: str


def collect_daily_universe(
    codes: Iterable[str],
    *,
    cache_root: str | Path,
    checkpoint_path: str | Path,
    lookback: int = 260,
    fetcher: Callable[..., pd.DataFrame] = fetch_daily_history,
    progress: Callable[[DailyProgressEvent], None] | None = None,
    now: datetime | None = None,
    max_workers: int = 15,
    incremental: bool = True,
    force_refresh: bool = False,
    cache_only: bool = False,
) -> DailyCollectionReport:
    """Collect daily histories concurrently with incremental update.

    When *incremental* is True (default), existing caches are reused if their
    latest date is the last settled trading day; only the tail is fetched if the cache
    is stale by a few days.  A full refetch is only triggered when the cache is
    missing or more than 5 days stale.
    """
    normalized_codes = _validate_codes(codes)
    if isinstance(lookback, bool) or not isinstance(lookback, int) or not 1 <= lookback <= 260:
        raise ValueError("lookback must be between 1 and 260")

    cache_dir = Path(cache_root)
    memo_path = cache_dir / "_indicator_memo.json"
    try:
        indicator_memo = json.loads(memo_path.read_text(encoding="utf-8"))
        if not isinstance(indicator_memo, dict):
            indicator_memo = {}
    except (OSError, ValueError):
        indicator_memo = {}
    checkpoint = Path(checkpoint_path)
    observed_at = _coerce_now(now)
    settled_date = _settled_trading_day(observed_at).isoformat()
    trading_date = observed_at.date().isoformat()
    started_at = observed_at.isoformat()
    start_monotonic = time.monotonic()
    state = _load_checkpoint(
        checkpoint,
        trading_date=trading_date,
        settled_date=settled_date,
        lookback=lookback,
        codes=normalized_codes,
    )

    _lock = threading.Lock()
    completed_codes: list[str] = list(state["completed_codes"])
    failed_codes: list[str] = []  # always retry previously failed codes
    total = len(normalized_codes)
    if force_refresh:
        completed_codes = []
        failed_codes = []
    # If the checkpoint shows all codes completed (previous run finished),
    # reset to empty so the incremental cache path can recompute indicators.
    if len(completed_codes) == total:
        completed_codes = []
        failed_codes = []
    success_count = 0
    cache_hit_count = 0
    failure_count = 0
    source_counts: dict[str, int] = {}
    errors: dict[str, str] = {}
    indicators_list: list[dict[str, object]] = []
    latest_date_distribution: dict[str, int] = {}
    latest_date_by_code: dict[str, str] = {}
    short_history: list[dict[str, object]] = []
    invalid_or_missing: list[dict[str, str]] = []
    indicator_insufficient: list[dict[str, object]] = []

    def _emit_progress(current_code: str = "", current_source: str = "", last_error: str = "") -> None:
        """Emit a DailyProgressEvent to the optional progress callback."""
        completed = success_count + cache_hit_count + failure_count
        elapsed = max(time.monotonic() - start_monotonic, 0.0)
        pending = total - completed
        rate_per_minute = (completed * 60.0 / elapsed) if elapsed else 0.0
        eta_seconds = _eta_seconds(completed, pending, elapsed)
        if progress is not None:
            progress(
                DailyProgressEvent(
                    completed=completed,
                    total=total,
                    success_count=success_count,
                    cache_hit_count=cache_hit_count,
                    failure_count=failure_count,
                    current_code=current_code,
                    current_source=current_source,
                    wall_time=_current_time().isoformat(),
                    elapsed_seconds=elapsed,
                    rate_per_minute=rate_per_minute,
                    eta_seconds=eta_seconds,
                    last_error=last_error,
                )
            )

    def _write_checkpoint() -> None:
        """Persist the current collection state so interrupted runs can resume."""
        with _lock:
            cc = list(completed_codes)
            fc = list(failed_codes)
        try:
            _atomic_write_json(
                checkpoint,
                _checkpoint_payload(
                    trading_date=trading_date,
                    settled_date=settled_date,
                    lookback=lookback,
                    codes=normalized_codes,
                    completed_codes=cc,
                    failed_codes=fc,
                    updated_at=_current_time(),
                ),
            )
        except Exception:  # noqa: BLE001 - checkpoint is non-critical
            pass

    def _fetch_one(code: str) -> _FetchResult:
        """Fetch and cache one code. Returns result with pre-computed indicators."""
        nonlocal cache_hit_count, success_count, failure_count
        nonlocal source_counts, errors, indicators_list
        nonlocal latest_date_distribution, latest_date_by_code, short_history, invalid_or_missing, indicator_insufficient
        cache_path = cache_dir / f"{code}.json"
        observed_dt = _coerce_now(now)

        if cache_only:
            existing = _read_existing_cache(cache_path, code)
            if existing is not None:
                existing_frame, existing_meta = existing
                existing_frame = _exclude_unsettled_current_day_bar(existing_frame, observed_dt)
                if not existing_frame.empty:
                    latest_str = str(existing_frame["date"].iloc[-1])
                    actual_rows = len(existing_frame)
                    indicators = _cached_indicators(
                        existing_frame, observed_dt, cache_path, memory=indicator_memo
                    )
                    cached_src = str(existing_meta["source"])
                    with _lock:
                        cache_hit_count += 1
                        source_counts[cached_src] = source_counts.get(cached_src, 0) + 1
                        _mark_completed(completed_codes, failed_codes, code)
                        indicators_list.append({"code": code, **indicators})
                        latest_date_distribution[latest_str] = latest_date_distribution.get(latest_str, 0) + 1
                        latest_date_by_code[code] = latest_str
                        if actual_rows < lookback:
                            short_history.append({"code": code, "actual_rows": actual_rows, "reason": "short_history"})
                        _track_indicator_quality(code, actual_rows, indicators, indicator_insufficient)
                    return _FetchResult(
                        code=code, source=cached_src, error="",
                        indicators=indicators, actual_rows=actual_rows, latest_date=latest_str,
                    )
            error = "cache_only_missing_or_invalid"
            with _lock:
                failure_count += 1
                errors[code] = error
                _mark_failed(completed_codes, failed_codes, code)
                invalid_or_missing.append({"code": code, "reason": error})
            return _FetchResult(
                code=code, source="", error=error,
                indicators=None, actual_rows=0, latest_date="",
            )

        # --- incremental: try to reuse existing cache (skip if force_refresh) ---
        if incremental and not force_refresh:
            existing = _read_existing_cache(cache_path, code)
            if existing is not None:
                existing_frame, existing_meta = existing
                filtered_existing = _exclude_unsettled_current_day_bar(existing_frame, observed_dt)
                if filtered_existing.empty:
                    existing = None
                elif len(filtered_existing) != len(existing_frame):
                    existing_frame = filtered_existing
                    _write_cache_entry(
                        cache_path, code, existing_frame, trading_date, lookback,
                        str(existing_meta["source"]),
                        _normalize_source_errors(existing_meta.get("source_errors")),
                    )
                if existing is not None:
                    latest_str = str(existing_frame["date"].iloc[-1])
                    try:
                        latest_date = datetime.strptime(latest_str, "%Y-%m-%d").date()
                        days_behind = (observed_dt.date() - latest_date).days
                    except ValueError:
                        days_behind = 999

                    if latest_str == settled_date:
                        requested_lb = int(existing_meta.get("requested_lookback", 0))
                        if requested_lb >= lookback:
                            # cache is fresh AND has enough lookback — reuse without any network call
                            indicators = _cached_indicators(existing_frame, observed_dt, cache_path, memory=indicator_memo)
                            actual_rows = len(existing_frame)
                            with _lock:
                                cache_hit_count += 1
                                cached_src = str(existing_meta["source"])
                                source_counts[cached_src] = source_counts.get(cached_src, 0) + 1
                                _mark_completed(completed_codes, failed_codes, code)
                                indicators_list.append({"code": code, **indicators})
                                latest_date_distribution[latest_str] = latest_date_distribution.get(latest_str, 0) + 1
                                latest_date_by_code[code] = latest_str
                                if actual_rows < lookback:
                                    short_history.append({"code": code, "actual_rows": actual_rows, "reason": "short_history"})
                                _track_indicator_quality(code, actual_rows, indicators, indicator_insufficient)
                            return _FetchResult(
                                code=code, source=cached_src, error="",
                                indicators=indicators,
                                actual_rows=actual_rows,
                                latest_date=latest_str,
                            )
                        # cache date is fresh but lookback insufficient — fall through to full fetch for backfill
                    elif days_behind <= 5:
                        # slightly stale — fetch tail only, then merge
                        try:
                            tail = fetcher(code, lookback_days=days_behind + 3, source="auto", retries=2)
                            tail_frame = _exclude_unsettled_current_day_bar(
                                _normalize_history(tail, lookback), observed_dt
                            )
                            merged = _merge_frames(existing_frame, tail_frame, lookback)
                            actual_rows = len(merged)
                            latest_str = str(merged["date"].iloc[-1])
                            actual_source = str(tail.attrs.get("daily_source") or "").strip()
                            if not actual_source:
                                raise ValueError("daily source is missing")
                            source_errors = _normalize_source_errors(tail.attrs.get("source_errors"))
                            _write_cache_entry(cache_path, code, merged, trading_date, lookback, actual_source, source_errors)
                            indicators = _cached_indicators(merged, observed_dt, cache_path, memory=indicator_memo)
                            with _lock:
                                success_count += 1
                                source_counts[actual_source] = source_counts.get(actual_source, 0) + 1
                                _mark_completed(completed_codes, failed_codes, code)
                                indicators_list.append({"code": code, **indicators})
                                latest_date_distribution[latest_str] = latest_date_distribution.get(latest_str, 0) + 1
                                latest_date_by_code[code] = latest_str
                                if actual_rows < lookback:
                                    short_history.append({"code": code, "actual_rows": actual_rows, "reason": "short_history"})
                                _track_indicator_quality(code, actual_rows, indicators, indicator_insufficient)
                            return _FetchResult(
                                code=code, source=actual_source, error="",
                                indicators=indicators,
                                actual_rows=actual_rows,
                                latest_date=latest_str,
                            )
                        except Exception:
                            # tail fetch failed — fall through to full fetch
                            pass

        # --- full fetch (fallback) ---
        try:
            history = fetcher(code, lookback_days=lookback, source="auto", retries=2)
            frame = _exclude_unsettled_current_day_bar(
                _normalize_history(history, lookback), observed_dt
            )
            actual_rows = len(frame)
            latest_str = str(frame["date"].iloc[-1])
            actual_source = str(history.attrs.get("daily_source") or "").strip()
            if not actual_source:
                raise ValueError("daily source is missing")
            source_errors = _normalize_source_errors(history.attrs.get("source_errors"))
            _write_cache_entry(cache_path, code, frame, trading_date, lookback, actual_source, source_errors)
            indicators = _cached_indicators(frame, observed_dt, cache_path, memory=indicator_memo)
            with _lock:
                success_count += 1
                source_counts[actual_source] = source_counts.get(actual_source, 0) + 1
                _mark_completed(completed_codes, failed_codes, code)
                indicators_list.append({"code": code, **indicators})
                latest_date_distribution[latest_str] = latest_date_distribution.get(latest_str, 0) + 1
                latest_date_by_code[code] = latest_str
                if actual_rows < lookback:
                    short_history.append({"code": code, "actual_rows": actual_rows, "reason": "short_history"})
                _track_indicator_quality(code, actual_rows, indicators, indicator_insufficient)
            return _FetchResult(
                code=code, source=actual_source, error="",
                indicators=indicators,
                actual_rows=actual_rows,
                latest_date=latest_str,
            )
        except Exception as exc:  # noqa: BLE001 - one code must not stop the batch
            error = _neutral_error(str(exc) or type(exc).__name__)
            with _lock:
                failure_count += 1
                errors[code] = error
                _mark_failed(completed_codes, failed_codes, code)
                invalid_or_missing.append({"code": code, "reason": "fetch_error"})
            return _FetchResult(
                code=code, source="", error=error,
                indicators=None, actual_rows=0, latest_date="",
            )

    _emit_progress()
    completed_after_last_checkpoint = 0
    completed_after_last_log = 0

    # 断点现在与settled_date绑定（见_load_checkpoint）：同settled日的断点中
    # “已完成”的股票仍需缓存可读才允许跳过；损坏或缺失的对象重新进入采集。
    def _cache_readable(code: str) -> bool:
        return _read_existing_cache(cache_dir / f"{code}.json", code) is not None

    done_set = {code for code in completed_codes if _cache_readable(code)}

    # --- audit checkpoint-skipped codes so short_history, indicators, etc. stay accurate ---
    def _audit_skipped(code: str) -> None:
        """Re-audit a checkpoint-skipped code from its cache."""
        nonlocal cache_hit_count
        cache_path = cache_dir / f"{code}.json"
        existing = _read_existing_cache(cache_path, code)
        if existing is None:
            with _lock:
                invalid_or_missing.append({"code": code, "reason": "checkpoint_cache_missing"})
            return
        existing_frame, existing_meta = existing
        latest_str = str(existing_frame["date"].iloc[-1])
        actual_rows = len(existing_frame)
        indicators = _cached_indicators(existing_frame, observed_at, cache_path, memory=indicator_memo)
        cached_src = str(existing_meta["source"])
        with _lock:
            cache_hit_count += 1
            source_counts[cached_src] = source_counts.get(cached_src, 0) + 1
            indicators_list.append({"code": code, **indicators})
            latest_date_distribution[latest_str] = latest_date_distribution.get(latest_str, 0) + 1
            latest_date_by_code[code] = latest_str
            if actual_rows < lookback:
                short_history.append({"code": code, "actual_rows": actual_rows, "reason": "short_history"})
            _track_indicator_quality(code, actual_rows, indicators, indicator_insufficient)

    for code in normalized_codes:
        if code in done_set:
            _audit_skipped(code)

    pending_codes = [c for c in normalized_codes if c not in done_set]

    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        futures = {executor.submit(_fetch_one, code): code for code in pending_codes}
        for future in as_completed(futures):
            result = future.result()
            with _lock:
                completed_after_last_checkpoint += 1
                completed_after_last_log += 1

            if completed_after_last_checkpoint >= 100:
                _write_checkpoint()
                completed_after_last_checkpoint = 0

            if completed_after_last_log >= 50:
                _emit_progress(
                    current_code=result.code,
                    current_source=result.source,
                    last_error=result.error,
                )
                completed_after_last_log = 0

    _write_checkpoint()
    try:
        _atomic_write_json(memo_path, indicator_memo)
    except OSError:
        pass
    _emit_progress()

    elapsed = max(time.monotonic() - start_monotonic, 0.0)
    return DailyCollectionReport(
        trading_date=trading_date,
        total_count=total,
        success_count=success_count,
        cache_hit_count=cache_hit_count,
        failure_count=failure_count,
        pending_count=0,
        source_counts=source_counts,
        errors=errors,
        started_at=started_at,
        finished_at=_current_time().isoformat(),
        elapsed_seconds=elapsed,
        checkpoint_path=checkpoint,
        cache_root=cache_dir,
        indicators=indicators_list,
        latest_date_distribution=latest_date_distribution,
        latest_date_by_code=latest_date_by_code,
        short_history=short_history,
        invalid_or_missing_cache=invalid_or_missing,
        indicator_insufficient=indicator_insufficient,
    )


def read_daily_cache(path: str | Path) -> tuple[pd.DataFrame, dict[str, object]]:
    """Read and validate a collector cache entry."""
    try:
        payload = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError("daily cache cannot be read") from exc
    if not isinstance(payload, dict):
        raise ValueError("daily cache must be a JSON object")
    required = {
        "schema_version",
        "code",
        "fetched_at",
        "trading_date",
        "requested_lookback",
        "actual_rows",
        "latest_date",
        "source",
        "source_errors",
        "volume_unit",
        "rows",
    }
    if set(payload) != required or not _is_schema_version(payload["schema_version"]):
        raise ValueError("daily cache schema is invalid")
    if not isinstance(payload["rows"], list) or not payload["rows"] or len(payload["rows"]) > 260:
        raise ValueError("daily cache has no rows")
    if not all(isinstance(row, dict) and set(row) == set(_DAILY_COLUMNS) for row in payload["rows"]):
        raise ValueError("daily cache row shape is invalid")
    frame = pd.DataFrame(payload["rows"], columns=_DAILY_COLUMNS)
    dates = pd.to_datetime(frame["date"], errors="coerce")
    if dates.isna().any() or not dates.is_monotonic_increasing or dates.duplicated().any():
        raise ValueError("daily cache dates are invalid")
    normalized = _normalize_history(frame, 260)
    if len(normalized) != len(frame):
        raise ValueError("daily cache rows are invalid")
    frame = normalized
    metadata = {key: value for key, value in payload.items() if key != "rows"}
    if not _metadata_matches_frame(metadata, frame):
        raise ValueError("daily cache metadata is invalid")
    return frame, metadata


def _validate_codes(codes: Iterable[str]) -> list[str]:
    normalized = list(codes)
    if any(not isinstance(code, str) or len(code) != 6 or not code.isdigit() for code in normalized):
        raise ValueError("codes must be unique six-digit strings")
    if len(set(normalized)) != len(normalized):
        raise ValueError("codes must be unique six-digit strings")
    return normalized


def _coerce_now(now: datetime | None) -> datetime:
    observed = now or _current_time()
    return observed.astimezone() if observed.tzinfo is None else observed


def _current_time() -> datetime:
    return datetime.now().astimezone()


def _normalize_history(history: pd.DataFrame, lookback: int) -> pd.DataFrame:
    if not isinstance(history, pd.DataFrame) or history.empty:
        raise ValueError("daily history is empty")
    selected: dict[str, pd.Series] = {}
    for target, aliases in _COLUMN_ALIASES.items():
        column = next((name for name in aliases if name in history.columns), None)
        if column is not None:
            selected[target] = history[column]
    if "date" not in selected or "close" not in selected:
        raise ValueError("daily history lacks date or close")
    normalized = pd.DataFrame(selected)
    normalized["date"] = pd.to_datetime(normalized["date"], errors="coerce")
    normalized["close"] = pd.to_numeric(normalized["close"], errors="coerce")
    normalized = normalized.dropna(subset=["date", "close"])
    if normalized.empty:
        raise ValueError("daily history has no usable close data")
    for column in ("open", "high", "low", "volume", "amount"):
        normalized[column] = pd.to_numeric(normalized.get(column), errors="coerce")
    normalized = normalized.drop_duplicates(subset=["date"], keep="last")
    normalized = normalized.sort_values("date").tail(lookback).reset_index(drop=True)
    normalized["date"] = normalized["date"].dt.date.astype(str)
    return normalized.loc[:, _DAILY_COLUMNS]


def _cache_payload(
    *,
    code: str,
    frame: pd.DataFrame,
    trading_date: str,
    lookback: int,
    fetched_at: datetime,
    source: str,
    source_errors: list[str],
) -> dict[str, object]:
    rows = frame.to_dict(orient="records")
    return {
        "schema_version": _SCHEMA_VERSION,
        "code": code,
        "fetched_at": fetched_at.isoformat(),
        "trading_date": trading_date,
        "requested_lookback": lookback,
        "actual_rows": len(frame),
        "latest_date": str(frame["date"].iloc[-1]),
        "source": source,
        "source_errors": source_errors,
        "volume_unit": "shares",
        "rows": rows,
    }


def _write_cache_entry(
    cache_path: Path,
    code: str,
    frame: pd.DataFrame,
    trading_date: str,
    lookback: int,
    source: str,
    source_errors: list[str],
) -> None:
    """Write a cache entry, reusing _cache_payload + _atomic_write_json."""
    payload = _cache_payload(
        code=code,
        frame=frame,
        trading_date=trading_date,
        lookback=lookback,
        fetched_at=_current_time(),
        source=source,
        source_errors=source_errors,
    )
    _atomic_write_json(cache_path, payload)


def _read_existing_cache(
    path: Path, code: str
) -> tuple[pd.DataFrame, dict[str, object]] | None:
    """Read an existing cache entry without strict trading_date/lookback checks.

    Used by incremental mode to decide whether the cache is fresh enough.
    """
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return None
    if not isinstance(payload, dict):
        return None
    if not _is_schema_version(payload.get("schema_version")):
        return None
    if payload.get("code") != code:
        return None
    rows = payload.get("rows")
    if not isinstance(rows, list) or not rows:
        return None
    if not all(isinstance(row, dict) and set(row) == set(_DAILY_COLUMNS) for row in rows):
        return None
    frame = pd.DataFrame(rows, columns=list(_DAILY_COLUMNS))
    dates = pd.to_datetime(frame["date"], errors="coerce")
    if dates.isna().any() or not dates.is_monotonic_increasing or dates.duplicated().any():
        return None
    if len(frame) > 260:
        return None
    metadata = {key: value for key, value in payload.items() if key != "rows"}
    return frame, metadata


def _cached_indicators(frame: pd.DataFrame, observed_at: datetime, cache_path: Path,
                       *, memory: dict | None = None) -> dict[str, object]:
    """Reuse only identical daily inputs, date/phase and indicator implementation.

    Preserve calculated_at from the actual calculation; this is never a quote cache.
    Cache I/O failure does not make usable price history unavailable.
    """
    from datetime import timedelta, timezone
    local = observed_at.astimezone(timezone(timedelta(hours=8)))
    digest = hashlib.sha256(pd.util.hash_pandas_object(frame, index=True).values.tobytes())
    digest.update(str(tuple(frame.columns)).encode())
    # The normalized frame already excludes an unsettled current-day bar.  The
    # indicator values therefore depend on the formula version and exact daily
    # rows, not on which intraday slot reads them.  Keeping date/phase in this
    # key forced all 5,000+ indicators to be recomputed every morning.
    key = f"{_INDICATOR_FORMULA_VERSION}:{digest.hexdigest()}"
    try:
        cached = memory.get(cache_path.stem, {}) if memory is not None else json.loads(cache_path.read_text(encoding="utf-8"))
        cached_key = str(cached.get("key") or "")
        digest_matches_legacy = (
            cached_key.startswith(f"{_INDICATOR_FORMULA_VERSION}:")
            and cached_key.rsplit(":", 1)[-1] == digest.hexdigest()
        )
        if ((cached_key == key or digest_matches_legacy)
                and isinstance(cached.get("indicators"), dict) and cached["indicators"]):
            result = dict(cached["indicators"])
            if memory is not None and cached_key != key:
                memory[cache_path.stem] = {"key": key, "indicators": dict(cached["indicators"])}
            return result
    except (OSError, ValueError, AttributeError):
        pass
    result = _compute_indicators_safe(frame, local)
    if result:
        if memory is not None:
            memory[cache_path.stem] = {"key": key, "indicators": result}
            return result
        try:
            _atomic_write_json(cache_path, {"key": key, "indicators": result})
        except OSError:
            pass
    return result


def _compute_indicators_safe(
    frame: pd.DataFrame, observed_at: datetime
) -> dict[str, object]:
    """Compute indicators, returning empty dict on failure."""
    try:
        trading_date = observed_at.date().isoformat() if observed_at else None
        return compute_daily_indicators(frame, calculated_at=observed_at, trading_date=trading_date)
    except Exception:
        return {}


def _track_indicator_quality(
    code: str,
    actual_rows: int,
    indicators: dict[str, object],
    indicator_insufficient: list[dict[str, object]],
) -> None:
    """Track codes with insufficient history for meaningful indicator computation."""
    if actual_rows < _MIN_INDICATOR_ROWS:
        indicator_insufficient.append({
            "code": code,
            "actual_rows": actual_rows,
            "min_required": _MIN_INDICATOR_ROWS,
            "ma5": indicators.get("ma5"),
            "ma10": indicators.get("ma10"),
        })


def _merge_frames(
    existing: pd.DataFrame, tail: pd.DataFrame, lookback: int
) -> pd.DataFrame:
    """Merge existing cache with newly fetched tail, deduplicate, keep last *lookback* rows."""
    combined = pd.concat([existing, tail], ignore_index=True)
    combined = combined.drop_duplicates(subset=["date"], keep="last")
    combined = combined.sort_values("date").tail(lookback).reset_index(drop=True)
    combined["date"] = combined["date"].astype(str)
    return combined.loc[:, list(_DAILY_COLUMNS)]


def _metadata_matches_frame(metadata: dict[str, object], frame: pd.DataFrame) -> bool:
    return (
        isinstance(metadata["code"], str)
        and len(metadata["code"]) == 6
        and metadata["code"].isdigit()
        and _is_timezone_aware_iso(metadata["fetched_at"])
        and isinstance(metadata["trading_date"], str)
        and _is_non_bool_int(metadata["requested_lookback"])
        and 1 <= metadata["requested_lookback"] <= 260
        and _is_non_bool_int(metadata["actual_rows"])
        and metadata["actual_rows"] == len(frame)
        and 0 < len(frame) <= 260
        and metadata["latest_date"] == str(frame["date"].iloc[-1])
        and isinstance(metadata["source"], str)
        and bool(metadata["source"].strip())
        and isinstance(metadata["source_errors"], list)
        and all(isinstance(item, str) for item in metadata["source_errors"])
    )


def _normalize_source_errors(value: object) -> list[str]:
    return [str(item) for item in value] if isinstance(value, (list, tuple)) else []


def _load_checkpoint(
    path: Path, *, trading_date: str, settled_date: str, lookback: int, codes: list[str],
) -> dict[str, list[str]]:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {"completed_codes": [], "failed_codes": []}
    if not isinstance(payload, dict):
        return {"completed_codes": [], "failed_codes": []}
    if (
        set(payload)
        != _CHECKPOINT_FIELDS
        or not _is_non_bool_int(payload.get("schema_version"))
        or payload.get("schema_version") != _CHECKPOINT_SCHEMA_VERSION
        or payload.get("trading_date") != trading_date
        # 断点必须与本次所需的已收盘交易日关联：盘中轮（settled=T-1）写的断点
        # 在收盘轮（settled=T）自然失效，已完成清单不能跨目标日复用。
        or payload.get("settled_date") != settled_date
        or not _is_non_bool_int(payload.get("requested_lookback"))
        or payload["requested_lookback"] != lookback
        or payload.get("total_codes") != codes
        or not _valid_checkpoint_codes(payload.get("completed_codes"), codes)
        or not _valid_checkpoint_codes(payload.get("failed_codes"), codes)
        or set(payload["completed_codes"]) & set(payload["failed_codes"])
        or not _is_timezone_aware_iso(payload.get("updated_at"))
    ):
        return {"completed_codes": [], "failed_codes": []}
    return {
        "completed_codes": list(payload["completed_codes"]),
        "failed_codes": list(payload["failed_codes"]),
    }


def _is_schema_version(value: object) -> bool:
    return _is_non_bool_int(value) and value == _SCHEMA_VERSION


def _is_non_bool_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _is_timezone_aware_iso(value: object) -> bool:
    if not isinstance(value, str):
        return False
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return False
    return parsed.tzinfo is not None and parsed.utcoffset() is not None


def _valid_checkpoint_codes(value: object, codes: list[str]) -> bool:
    return (
        isinstance(value, list)
        and all(isinstance(code, str) and code in codes for code in value)
        and len(value) == len(set(value))
    )


def _checkpoint_payload(
    *,
    trading_date: str,
    settled_date: str,
    lookback: int,
    codes: list[str],
    completed_codes: list[str],
    failed_codes: list[str],
    updated_at: datetime,
) -> dict[str, object]:
    return {
        "schema_version": _CHECKPOINT_SCHEMA_VERSION,
        "trading_date": trading_date,
        "settled_date": settled_date,
        "requested_lookback": lookback,
        "total_codes": codes,
        "completed_codes": completed_codes,
        "failed_codes": failed_codes,
        "updated_at": updated_at.isoformat(),
    }


def _mark_completed(completed_codes: list[str], failed_codes: list[str], code: str) -> None:
    if code not in completed_codes:
        completed_codes.append(code)
    if code in failed_codes:
        failed_codes.remove(code)


def _mark_failed(completed_codes: list[str], failed_codes: list[str], code: str) -> None:
    if code in completed_codes:
        completed_codes.remove(code)
    if code not in failed_codes:
        failed_codes.append(code)


def _eta_seconds(completed: int, pending: int, elapsed_seconds: float) -> float | None:
    if pending == 0:
        return 0.0
    if completed == 0 or elapsed_seconds == 0:
        return None
    return pending / (completed / elapsed_seconds)



