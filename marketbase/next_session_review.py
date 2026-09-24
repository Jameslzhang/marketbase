"""Read-only cross-session recommendation and confirmed-position exit review."""
from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pandas as pd

from marketbase.strategy_v9 import STRATEGY_VERSION, build_exit_contract, number

POSITIONS_PATH = Path('D:/Users/Documents/分析/data/a_share_positions/current.json')


def calendar_days(data_root: Path) -> list[str]:
    try:
        return sorted(set(pd.read_csv(data_root/'cache/trade_calendar.csv', dtype=str)['trade_date'].dropna()))
    except (OSError, ValueError, KeyError):
        return []


def read_json(path):
    try:
        return json.loads(Path(path).read_text(encoding='utf-8'))
    except (OSError, ValueError):
        return {}


def build_next_session_review(data_root: Path, now: datetime, quotes: dict,
                              *, positions_path: Path = POSITIONS_PATH) -> dict:
    if now.tzinfo is None:
        raise ValueError('review time must be timezone-aware')
    now = now.astimezone(ZoneInfo('Asia/Shanghai'))
    today = now.date().isoformat()
    days = calendar_days(data_root)
    earlier = [day for day in days if day < today]
    previous = earlier[-1] if today in days and earlier else None
    plans = {}
    if previous:
        # Include every prior round/version, not only yesterday's final top 3.
        for path in sorted((data_root/'scheduled'/previous).glob('*/plan.json')):
            for plan in read_json(path).get('plans', []):
                key = plan.get('plan_id') or f'{path}:{plan.get("code")}'
                plans.setdefault(key, {**plan, 'source_path': str(path)})
    ledger = read_json(positions_path)
    ledger_time = ledger.get('updated_at')
    try:
        stamp = datetime.fromisoformat(ledger_time)
        ledger_fresh = stamp.tzinfo is not None and stamp.astimezone(now.tzinfo).date().isoformat() == today and stamp <= now
    except (TypeError, ValueError):
        ledger_fresh = False
    status = 'current' if ledger_fresh else 'stale' if ledger else 'missing'
    positions = {str(p.get('code', '')).zfill(6): p for p in ledger.get('positions', []) if isinstance(p, dict)}
    items = list(plans.values())
    # Position records do not silently adopt a newly computed plan for that code.
    items += [{**p, 'plan_id': None, '_position': True, 'source_path': str(positions_path)} for p in positions.values()]
    reviews = []
    for item in items:
        code = str(item.get('code', '')).zfill(6)
        is_position = item.get('_position') is True
        holding = is_position and ledger_fresh and number(item.get('quantity')) is not None
        quote = quotes.get(code, {})
        price = number(quote.get('price'))
        observed = quote.get('price_observed_at') or quote.get('observed_at')
        try:
            observed_time = datetime.fromisoformat(str(observed))
            if not quote.get("price_observed_at") and quote.get("quote_time"):
                clock = str(quote["quote_time"])
                if len(clock) == 8 and clock.count(":") == 2:
                    observed_time = datetime.combine(observed_time.date(), datetime.strptime(clock, "%H:%M:%S").time(), observed_time.tzinfo)
                else:
                    observed_time = datetime.fromisoformat(clock)
                observed = observed_time.isoformat()
            age = (now-observed_time).total_seconds() if observed_time.tzinfo else None
        except (TypeError, ValueError):
            age = None
        fresh = price is not None and age is not None and -30 <= age <= 120
        protect = number(item.get('protection_price')) or number(item.get('execution_stop'))
        target = number((item.get('target_1') or {}).get('low'))
        entry_day = item.get('purchase_date') or item.get('entry_trade_date') or (today if item.get('slot') == '1530' else previous if not is_position else None)
        contract = item.get('exit_contract') or build_exit_contract(str(entry_day), days)
        due = contract.get('time_exit_at')
        time_due = bool(due and now >= datetime.fromisoformat(due))
        available = number(item.get('available_quantity')) if holding else None
        same_day = entry_day == today
        if same_day:
            signal = 't1_locked' if holding else 'new_session_plan_not_position'
        elif not fresh:
            signal = 'quote_stale' if price is not None and age is not None else 'quote_missing'
        elif protect is not None and price <= protect:
            signal = 'structural_stop_exit' if holding else 'stop_crossed_if_held'
        elif target is not None and price >= target:
            signal = 'target_exit' if holding else 'target_reached_if_held'
        elif time_due:
            signal = 'time_exit' if holding else 'time_exit_if_held'
        else:
            signal = 'exit_watch' if holding else 'historical_plan_review'
        actionable = holding and available is not None and fresh and not same_day and signal in {'structural_stop_exit','target_exit','time_exit'}
        reviews.append(dict(code=code, name=item.get('name', code), plan_id=item.get('plan_id'),
            source_path=item.get('source_path'), holding_confirmed=holding,
            quantity=item.get('quantity') if holding else None, available_quantity=item.get('available_quantity') if holding else None,
            price=price, observed_at=observed, quote_age_seconds=age, protection_price=protect,
            target_1=target, exit_contract=contract, time_exit_due=time_due,
            exit_signal=signal, actionable=actionable,
            position_status='confirmed_today' if holding else 'stale_position_unconfirmed' if is_position else 'plan_not_execution',
            missing_fields=[key for key,value in [('price',price),('observed_at',observed),('protection_price',protect),('target_1',target)] if value is None]))
    return dict(strategy_version=STRATEGY_VERSION, status='reviewed' if previous else 'calendar_missing',
                reviewed_at=now.isoformat(), previous_trade_date=previous, positions_status=status,
                positions_updated_at=ledger_time, positions_source=str(positions_path), reviews=reviews,
                execution_note='历史计划不等于持仓；仅核验本轮条件，不证明两轮之间成交或目标触发顺序')


def review_from_handoff(data_root: Path, now: datetime, handoff: dict, decision: dict) -> dict:
    snapshot = read_json(handoff.get('market_snapshot_path', ''))
    rows = snapshot.get('rows', []) if isinstance(snapshot, dict) else []
    quotes = {str(r.get('code', '')).zfill(6): r for r in rows}
    for row in decision.get('audit_rows', []):
        if row.get('price_observed_at'):
            quotes[str(row.get('code', '')).zfill(6)] = row
    return build_next_session_review(data_root, now, quotes)


def render_exit_review(review: dict) -> list[str]:
    lines = ['', '### 昨日计划与持仓次日退出复核', '',
             f"上一交易日：{review.get('previous_trade_date')}；持仓台账：{review.get('positions_status')}；复核状态：{review.get('status')}。",
             '历史研究计划不代表真实持仓；旧台账数量不作为当前可卖数量。',
             'time_exit_if_held：若实际持有则已到时间退出点；stop_crossed_if_held：当前已跌破原保护；target_reached_if_held：当前到达原第一目标。',
             'quote_stale/quote_missing：报价过期/缺失，不能给出当前执行卖价；t1_locked：当日买入不可卖。',
             f"错误：{review.get('error', '无')}", '',
             '|对象/计划|持仓确认|当前价/时间|保护/第一目标|退出状态|时间退出到期|',
             '|---|---|---|---|---|---|']
    for r in review.get('reviews', []):
        lines.append(f"|{r.get('name')} {r.get('code')} / {r.get('plan_id') or '持仓记录'}|{r.get('holding_confirmed')}|{r.get('price')} / {r.get('observed_at')}|{r.get('protection_price')} / {r.get('target_1')}|{r.get('exit_signal')}|{r.get('time_exit_due')}|")
    if not review.get('reviews'):
        lines.append('无可核验对象；不等同于已清仓。')
    return lines
