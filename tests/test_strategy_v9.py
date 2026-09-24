import json
from datetime import datetime
from pathlib import Path

import pandas as pd
import pytest


def test_entry_zone_anchors_to_structure_not_moving_snapshot():
    from marketbase.strategy_v9 import build_entry_plan
    row = dict(price=100.1, atr14=2, ma5=100, ma10=99, ma20=97,
               low=99.5, high=105, high_20d=108, boll_upper=110, trend_aligned=True)
    first = build_entry_plan(row)
    later = build_entry_plan({**row, 'price': 100.15})
    assert first['entry_mode'] == 'trend_continuation'
    assert first['buy_low'] <= row['price'] <= first['buy_high']
    assert first['confirm_price'] == 100
    assert first['confirmation_price_source'] == 'ma5'
    assert (first['buy_low'], first['buy_high']) == (later['buy_low'], later['buy_high'])
    assert first['sell1_low'] == 105


def test_breakout_is_distinct_from_pullback_and_preserves_real_resistance():
    from marketbase.strategy_v9 import build_entry_plan
    plan = build_entry_plan(dict(price=108.1, atr14=2, ma5=100, ma10=99,
                                ma20=97, low=107.5, high=112, high_20d=108,
                                boll_upper=115, trend_aligned=True))
    assert plan['entry_mode'] == 'breakout'
    assert plan['confirm_price'] == 108
    assert plan['buy_low'] <= 108.1 <= plan['buy_high']
    assert plan['sell1_low'] == 112


def test_no_real_anchor_never_falls_back_to_price_minus_atr():
    from marketbase.strategy_v9 import build_entry_plan
    plan = build_entry_plan(dict(price=100, atr14=2))
    assert plan['buy_low'] is None
    assert plan['entry_plan_status'] == 'evidence_missing'


def test_close_resistance_not_skipped_to_make_rr_pass():
    from marketbase.strategy_v9 import build_entry_plan
    plan = build_entry_plan(dict(price=100, atr14=2, ma5=100, low=98,
                                high=100.3, high_20d=120, boll_upper=130, trend_aligned=True))
    active = next(p for p in plan['entry_alternatives'] if p['entry_mode']=='trend_continuation')
    assert active['sell1_low'] == 100.3
    assert active['entry_economics_ready'] is False


def test_exit_contract_uses_trading_calendar_not_next_calendar_day():
    from marketbase.strategy_v9 import build_exit_contract
    result = build_exit_contract('2026-09-25', ['2026-09-25', '2026-09-28', '2026-09-29'])
    assert result['next_exit_trade_date'] == '2026-09-28'
    assert result['time_exit_at'] == '2026-09-28T10:15:00+08:00'
    assert result['automatic_extension'] is False


def test_exit_contract_missing_calendar_not_weekday_guess():
    from marketbase.strategy_v9 import build_exit_contract
    assert build_exit_contract('2026-09-25', [])['status'] == 'calendar_missing'


def test_previous_session_review_does_not_drop_old_rank_and_is_not_a_holding(tmp_path):
    from marketbase.next_session_review import build_next_session_review
    cache=tmp_path/'cache';cache.mkdir()
    (cache/'trade_calendar.csv').write_text('trade_date\n2026-09-23\n2026-09-24\n2026-09-25\n')
    prior=tmp_path/'scheduled/2026-09-23/0945_old';prior.mkdir(parents=True)
    (prior/'plan.json').write_text(json.dumps({'plans':[{'code':'600001','name':'旧对象',
        'plan_id':'old-v1','buy_zone':{'low':98,'high':100},'protection_price':95,
        'target_1':{'low':105,'high':105},'first_published_at':'2026-09-23T09:45:00+08:00'}]}))
    now=datetime.fromisoformat('2026-09-24T10:15:00+08:00')
    result=build_next_session_review(tmp_path, now, {'600001':{'price':99,'observed_at':now.isoformat()}}, positions_path=tmp_path/'missing.json')
    assert result['previous_trade_date']=='2026-09-23'
    assert result['reviews'][0]['code']=='600001'
    assert result['reviews'][0]['holding_confirmed'] is False
    assert result['reviews'][0]['exit_signal']=='time_exit_if_held'
    assert result['reviews'][0]['actionable'] is False


@pytest.mark.parametrize('age,expected', [(0,'structural_stop_exit'),(180,'quote_stale')])
def test_confirmed_holdings_keep_risk_management_even_not_in_new_candidates(tmp_path,age,expected):
    from marketbase.next_session_review import build_next_session_review
    from datetime import timedelta
    cache=tmp_path/'cache';cache.mkdir()
    (cache/'trade_calendar.csv').write_text('trade_date\n2026-09-23\n2026-09-24\n2026-09-25\n')
    now=datetime.fromisoformat('2026-09-24T09:45:00+08:00')
    ledger=tmp_path/'positions.json'
    ledger.write_text(json.dumps({'updated_at':now.isoformat(),'positions':[{'code':'600002','quantity':100,
        'available_quantity':100,'purchase_date':'2026-09-23','execution_stop':95,'source':'user_confirmed_execution'}]}))
    result=build_next_session_review(tmp_path,now,{'600002':{'price':94,'observed_at':(now-timedelta(seconds=age)).isoformat()}},positions_path=ledger)
    assert result['reviews'][0]['exit_signal']==expected
    assert result['reviews'][0]['holding_confirmed'] is True


def test_old_ledger_does_not_invent_current_holdings(tmp_path):
    from marketbase.next_session_review import build_next_session_review
    ledger=tmp_path/'positions.json';ledger.write_text(json.dumps({'updated_at':'2026-07-30T09:50:00+08:00','positions':[{'code':'603019','quantity':300}]}))
    result=build_next_session_review(tmp_path,datetime.fromisoformat('2026-09-24T09:45:00+08:00'),{},positions_path=ledger)
    assert result['positions_status']=='stale'
    assert result['reviews'][0]['holding_confirmed'] is False
    assert result['reviews'][0]['quantity'] is None


def test_scan_uses_v9_entry_plan():
    import fast_t1_scan
    plan=fast_t1_scan.calc_entry_zones(pd.Series(dict(price=100.1,atr14=2,ma5=100,low=99.5,high=105,trend_aligned=True)))
    assert plan['strategy_version']=='9.0.0'
    assert plan['confirm_price']==100


def test_next_session_review_is_rendered_in_chat():
    from local_workflow import format_decision_result
    text=format_decision_result({'research_choices':[], 'next_session_review':{'status':'reviewed','previous_trade_date':'2026-09-23','positions_status':'stale','reviews':[{'code':'600001','name':'旧对象','holding_confirmed':False,'exit_signal':'time_exit_if_held','price':99,'quantity':None}]}})
    assert '次日退出' in text and '旧对象' in text and 'time_exit_if_held' in text


def test_resistance_inside_zone_is_not_skipped():
    from marketbase.strategy_v9 import build_entry_plan
    p=build_entry_plan(dict(price=100.1, atr14=2, ma5=100, low=99, high=100.15, trend_aligned=True))
    assert p['sell1_low']==100.15
    assert p['entry_economics_ready'] is False



def test_rounding_does_not_turn_anchor_into_its_own_support():
    from marketbase.strategy_v9 import build_entry_plan
    p=build_entry_plan(dict(price=65,atr14=2,ma20=64.967,low=64,high=70))
    assert p['protect']==64
    assert p['confirmation_price_source']=='ma20'


def test_v9_plan_accepts_evaluated_and_optional_second_target(tmp_path):
    from marketbase.plan_lifecycle import freeze_plan_bundle
    row=dict(code='600001',strategy_version='9.0.0',price=100,execution_score=70,buyable=True,buy_low=99.9,buy_high=100.2,confirm_price=99.9,chase_line=101,protect=99,sell1_low=104,sell1_high=104,confirmation_price_source='ma5')
    decision=dict(trade_date='2026-09-24',execution_status='evaluated',snapshot_age_seconds=0,audit_rows=[row],research_choices=[dict(code='600001',buyable=False)])
    bundle=freeze_plan_bundle(decision,slot='0945',published_at=datetime.fromisoformat('2026-09-24T09:45:00+08:00'),source_path=tmp_path/'decision.json',trading_calendar=['2026-09-24','2026-09-25'])
    assert bundle['plan_status']=='ready'
    assert bundle['plans'][0]['buyable_at_publication'] is True
    assert bundle['plans'][0]['exit_contract']['next_exit_trade_date']=='2026-09-25'


def test_v9_missing_exit_calendar_prevents_publication_buyable(tmp_path):
    from marketbase.plan_lifecycle import freeze_plan_bundle
    row=dict(code='600001',strategy_version='9.0.0',price=100,execution_score=70,buyable=True,buy_low=99.9,buy_high=100.2,confirm_price=99.9,chase_line=101,protect=99,sell1_low=104,sell1_high=104)
    decision=dict(trade_date='2026-09-24',execution_status='evaluated',snapshot_age_seconds=0,audit_rows=[row],research_choices=[dict(code='600001',buyable=False)])
    bundle=freeze_plan_bundle(decision,slot='0945',published_at=datetime.fromisoformat('2026-09-24T09:45:00+08:00'),source_path=tmp_path/'decision.json')
    assert bundle['plans'][0]['currently_buyable'] is False


def test_actual_quote_clock_not_collection_time(tmp_path):
    from marketbase.next_session_review import build_next_session_review
    ledger=tmp_path/'positions.json';ledger.write_text(json.dumps({'updated_at':'2026-09-24T10:15:00+08:00','positions':[{'code':'600001','quantity':100,'available_quantity':100,'purchase_date':'2026-09-23','execution_stop':95}]}))
    result=build_next_session_review(tmp_path,datetime.fromisoformat('2026-09-24T10:15:00+08:00'),{'600001':{'price':94,'quote_time':'10:10:00','observed_at':'2026-09-24T10:15:00+08:00'}},positions_path=ledger)
    assert result['reviews'][0]['exit_signal']=='quote_stale'
    assert result['reviews'][0]['quote_age_seconds']==300
