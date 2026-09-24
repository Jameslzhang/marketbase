"""Minute completion contract; timestamps are never rewritten for freshness."""
from datetime import datetime
import re

import pandas as pd

CN = "Asia/Shanghai"
BAR_LABEL_SEMANTICS = "interval_end_close_label"
BAR_LABEL_VERSION = "bar_end_close_label_v1"
START_LABEL = "interval_start_label"


def _stamp(value: object, day: str | None = None) -> pd.Timestamp:
    try:
        text = str(value).strip()
        if day and re.fullmatch(r"\d{4}", text):
            text = f"{text[:2]}:{text[2:]}"
        if day and re.fullmatch(r"\d{2}:\d{2}(:\d{2})?", text):
            text = f"{day}T{text}"
        stamp = pd.Timestamp(text)
        return stamp.tz_localize(CN) if stamp.tzinfo is None else stamp.tz_convert(CN)
    except (TypeError, ValueError):
        return pd.NaT


def completed_minute_mask(frame: pd.DataFrame, observed_at: datetime) -> pd.Series:
    """Explicit end labels close at N; untagged legacy rows wait until N+1.

    A row collected before its interval ended remains provisional even when read
    later. Unknown explicit semantics fail closed. Time-only legacy fixtures are
    interpreted on the observation date; dated input must match that date.
    """
    now = pd.Timestamp(observed_at)
    if now.tzinfo is None:
        raise ValueError("observed_at must be timezone-aware")
    now = now.tz_convert(CN)
    if frame.empty:
        return pd.Series(False, index=frame.index, dtype=bool)
    column = next((key for key in ("timestamp", "time", "minute") if key in frame), None)
    if column is None:
        return pd.Series(False, index=frame.index, dtype=bool)
    labels = pd.to_datetime(frame[column].map(lambda value: _stamp(value, now.date().isoformat())), utc=True).dt.tz_convert(CN)
    semantics = frame.get("bar_label_semantics", pd.Series(index=frame.index, dtype=object))
    legacy = semantics.isna() | semantics.eq("")
    end_label = semantics.eq(BAR_LABEL_SEMANTICS)
    known = legacy | end_label | semantics.eq(START_LABEL)
    ends = labels + pd.to_timedelta((~end_label).astype(int), unit="min")
    mask = known & labels.notna() & labels.map(lambda value: value.date() == now.date()) & ends.le(now)
    times = labels.map(lambda value: value.strftime("%H:%M") if pd.notna(value) else "")
    session = (times.gt("09:30") & times.le("11:30")) | (times.gt("13:00") & times.le("15:00"))
    mask &= ~end_label | session
    if "fetched_at" in frame:
        fetched = pd.to_datetime(frame["fetched_at"].map(_stamp), utc=True).dt.tz_convert(CN)
        # Missing fetch metadata in old files retains the conservative fallback.
        # A supplied but invalid timestamp does not qualify as missing metadata.
        missing = frame["fetched_at"].isna() | frame["fetched_at"].eq("")
        mask &= missing | (fetched.notna() & ends.le(fetched))
    return mask.fillna(False)
