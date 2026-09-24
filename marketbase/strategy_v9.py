"""V9: structure-anchored entry alternatives and calendar-based exit contracts.

These deterministic rules are not calibrated profit probabilities. Execution
still requires the independent data, minute, account and risk gates.
"""
from __future__ import annotations

import math
from typing import Mapping

STRATEGY_VERSION = "9.0.0"


def number(value):
    try:
        result = float(value)
        return result if math.isfinite(result) and result > 0 else None
    except (TypeError, ValueError):
        return None


def fee_rr(entry, protect, target):
    if None in (entry, protect, target) or not 0 < protect < entry < target:
        return None
    reward = target - entry - entry * .00025 - target * .00125
    return round(reward / (entry - protect + entry * .00025), 4)


def build_entry_plan(row: Mapping) -> dict:
    price, atr = number(row.get('price')), number(row.get('atr14'))
    alternatives = []
    # Anchors use actual supplied indicators/levels, not price minus ATR.
    specs = [('pullback', 'ma20'), ('breakout', 'high_20d')]
    if row.get('trend_aligned') is True or str(row.get('trend_aligned')) == 'True':
        specs.append(('trend_continuation', 'ma5'))
    if price and atr:
        for mode, source in specs:
            anchor = number(row.get(source))
            if anchor is None:
                continue
            low = round(anchor, 2)
            high = round(anchor + atr * .1, 2)
            support = [(number(row.get(key)), key) for key in ('low', 'low_20d', 'ma10', 'ma20', 'boll_lower')]
            support = [(value, key) for value, key in support if value and value < anchor and round(value, 2) < low]
            protect, protect_source = max(support, default=(None, None))
            resistance = sorted((number(row.get(key)), key) for key in ('high', 'high_20d', 'boll_upper')
                                if number(row.get(key)) and number(row.get(key)) > low)
            levels = sorted({value for value, _ in resistance})
            target1 = levels[0] if levels else None
            target2 = levels[1] if len(levels) > 1 else None
            protect = round(protect, 2) if protect else None
            rr = fee_rr(high, protect, target1)
            current_rr = fee_rr(price, protect, target1)
            in_zone = low <= price <= high
            alternatives.append(dict(
                entry_mode=mode, buy_low=low, buy_high=high,
                confirm_price=low, named_pivot=low,
                confirmation_price_source=source, protection_price_source=protect_source,
                chase_line=round((anchor + atr * .3) * 1.005, 2), protect=round(protect, 2) if protect else None,
                sell1_low=target1, sell1_high=target1, sell2_low=target2, sell2_high=target2,
                target_1_source=next((key for value, key in resistance if value == target1), None),
                target_2_source=next((key for value, key in resistance if value == target2), None),
                fee_adjusted_rr=rr, execution_fee_adjusted_rr=current_rr,
                rr_ratio=rr, atr=atr, entry_in_zone=in_zone,
                entry_distance_atr=round(max(low-price, price-high, 0)/atr, 4),
                entry_economics_ready=rr is not None and rr >= 1.5,
                target_rule_version='nearest_resistance_v1',
            ))
    def rank(plan):
        viable = plan['entry_economics_ready']
        return (viable and plan['entry_in_zone'], viable, -plan['entry_distance_atr'], plan['fee_adjusted_rr'] or -1)
    selected = max(alternatives, key=rank) if alternatives else {
        key: None for key in ('buy_low','buy_high','confirm_price','named_pivot',
        'confirmation_price_source','chase_line','protect','sell1_low','sell1_high',
        'sell2_low','sell2_high','rr_ratio','fee_adjusted_rr','entry_mode')}
    return {**selected, 'strategy_version': STRATEGY_VERSION,
            'entry_plan_status': 'structured' if alternatives else 'evidence_missing',
            'entry_alternatives': alternatives}


def entry_priority(row: Mapping) -> tuple:
    """Spend evidence budget on plausible complete trades before high scores."""
    economics = row.get('entry_economics_ready') is True
    return (economics and row.get('entry_in_zone') is True, economics,
            -(number(row.get('entry_distance_atr')) or 0),
            number(row.get('opportunity_score')) or 0)


def build_exit_contract(entry_trade_date: str, calendar: list[str]) -> dict:
    days = sorted(set(calendar))
    future = [day for day in days if day > entry_trade_date]
    ready = entry_trade_date in days and bool(future)
    next_day = future[0] if ready else None
    return dict(strategy_version=STRATEGY_VERSION, status='ready' if ready else 'calendar_missing',
                entry_trade_date=entry_trade_date, planned_holding_sessions=1,
                next_exit_trade_date=next_day, latest_exit_trade_date=next_day,
                time_exit_at=f'{next_day}T10:15:00+08:00' if next_day else None,
                automatic_extension=False,
                failure_exit_condition='首个可卖交易日的新鲜报价跌破原保护位，优先退出；不能因浮亏延期',
                target_exit_condition='到达原第一真实压力时优先兑现；第二目标不作为默认等待条件',
                time_exit_condition='次一交易日10:15仍持有则提出退出；报价失效仍提示到期风险，不编造卖价',
                extension_conditions='默认不延期；仅用户明确的新计划才可替换，并保留旧版')
