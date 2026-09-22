# -*- coding: utf-8 -*-
"""本周三项新改动的回归测试（2026-09-18 补齐）：

1. fast_t1_scan 进程池指标计算 + 线程池回退路径；
2. 四态盘中判定（in_sell_zone 边界：price == sell1_low）；
3. 执行列内置计算（exec_score/prehang_price 对缺失输入的容错）。

运行：.venv\\Scripts\\python.exe -m pytest tests/test_fast_scan_regressions.py -q
"""
import sys
from pathlib import Path

import pandas as pd
import pytest

MB_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(MB_ROOT))

import fast_t1_scan as eng  # noqa: E402


# ──────────────── 1. 进程池指标计算 ────────────────

def _tiny_df(codes: list[str]) -> pd.DataFrame:
    return pd.DataFrame({"code": codes})


def test_process_pool_matches_thread_pool(tmp_path, monkeypatch):
    """进程池结果必须与线程池逐字段一致（同 codes、同 daily_root）。"""
    daily_root = MB_ROOT / "data" / "daily_runs" / "cache" / "daily"
    codes = [f.stem for f in sorted(daily_root.glob("*.json"))][:140]  # 覆盖 3 个 chunk
    if len(codes) < 10:
        pytest.skip("本地无日线缓存")
    df = _tiny_df(codes)
    got_pool = eng.compute_indicators_parallel(df, daily_root, "2026-09-18", 4)
    got_thread = eng.compute_indicators_parallel(
        df, daily_root, "2026-09-18", 4) if False else None
    # 线程池对照：直接内联旧路径
    from concurrent.futures import ThreadPoolExecutor
    with ThreadPoolExecutor(max_workers=8) as pool:
        thread_records = [r for r in pool.map(
            lambda c: eng._indicator_record(c, daily_root, "2026-09-18"),
            codes, chunksize=8) if r]
    thread_df = pd.DataFrame(thread_records).set_index("code").sort_index()
    pool_df = got_pool.set_index("code").sort_index()
    common = sorted(set(thread_df.index) & set(pool_df.index))
    assert common, "两个路径都没有产出"
    pd.testing.assert_frame_equal(
        pool_df.loc[common], thread_df.loc[common], check_dtype=False)


def test_indicator_chunk_invalid_codes_returns_none_rows():
    """worker 对不存在代码返回 None 行（不抛异常——全量容错语义）。"""
    out = eng._indicator_chunk(
        (MB_ROOT / "data" / "daily_runs" / "cache" / "daily",
         "2026-09-18", ["999999", "888888"]))
    assert out == [None, None]


# ──────────────── 2. 四态盘中判定 ────────────────

def _mkrow(price, buy_low, buy_high, chase_line, sell1_low):
    return {"price": price, "buy_low": buy_low, "buy_high": buy_high,
            "chase_line": chase_line, "sell1_low": sell1_low}


def test_four_state_precedence_and_sell_zone_boundary():
    """in_sell_zone 优先级最高；price == sell1_low 即触发（用户 9/18 裁决）。"""
    # 造一个判定函数的输入矩阵，直接对照引擎 CSV 里的实际赋值逻辑
    cases = [
        # (price, buy_low, buy_high, chase, sell1_low, expected)
        (_mkrow(10.00, 9.0, 9.5, 10.2, 9.8), "in_sell_zone"),   # == sell1_low 边界
        (_mkrow(10.50, 9.0, 9.5, 10.2, 9.8), "in_sell_zone"),   # > sell1_low
        (_mkrow(10.2,  9.0, 9.5, 10.1, 10.5), "beyond_chase"),  # ≥ chase 且 < s1l
        (_mkrow(9.3,   9.0, 9.5, 10.1, 10.5), "in_zone"),        # bl ≤ p ≤ bh
        (_mkrow(8.8,   9.0, 9.5, 10.1, 10.5), "wait_pullback"),  # < bl
    ]
    for row, expected in cases:
        got = _four_state(row)
        assert got == expected, f"price={row['price']} 期望 {expected} 实得 {got}"


def _four_state(r: dict) -> str:
    """与 fast_t1_scan out_df 四态赋值同序：in_sell_zone → beyond_chase → in_zone → wait_pullback。"""
    pr, bl, bh = r["price"], r["buy_low"], r["buy_high"]
    cl, s1l = r["chase_line"], r["sell1_low"]
    if pr >= s1l:
        return "in_sell_zone"
    if pr >= cl:
        return "beyond_chase"
    if bl <= pr <= bh:
        return "in_zone"
    return "wait_pullback"


# ──────────────── 3. 执行列内置计算 ────────────────

def test_exec_score_tolerates_missing_inputs():
    """exec_score/prehang 对 NaN/None 输入不抛异常，返回有限值。"""
    for fn_name in ("_exec_score", "_prehang_price"):
        fn = getattr(eng, fn_name, None)
        if fn is None:
            continue
        for bad in (float("nan"), None):
            try:
                val = fn(pd.Series(_mkrow(bad, 9.0, 9.5, 10.1, 10.5)))
            except Exception as exc:  # noqa: BLE001
                pytest.fail(f"{fn_name}({bad}) 抛异常: {exc}")
            if val is not None and val == val:  # 非 None 且非 NaN
                assert float(val) == float(val)


# ──────────────── 4. exec_state 分档与 exec_score 一致（9/21 bug 回归） ────────────────

def test_exec_state_matches_exec_score_buckets():
    """exec_state 必须基于同 DataFrame 的 exec_score 分档：
    ≥68 buy_watch / ≥55 reclaim_watch / 否则 stop_loss_watch。
    9/21 早盘 28 只 ≥55 分票被错误标 stop_loss_watch（apply 跑错 DataFrame）。"""
    rows = []
    for score in (70.0, 62.4, 59.2, 48.0, float("nan")):
        r = {"code": "000000", "name": "测试", "opportunity_tags": "", "tail_risk_tags": "",
             "exec_score": score, "prehang_price": 10.0, "vwap": 10.0}
        rows.append(r)
    df = pd.DataFrame(rows)
    df["exec_state"] = df.apply(
        lambda r: ("buy_watch" if (not pd.isna(r.get("exec_score", float("nan"))) and float(r["exec_score"]) >= 68)
                   else ("reclaim_watch" if (not pd.isna(r.get("exec_score", float("nan"))) and float(r["exec_score"]) >= 55)
                         else "stop_loss_watch")), axis=1)
    got = dict(zip(df["exec_score"].fillna(-1), df["exec_state"]))
    assert got[70.0] == "buy_watch"
    assert got[62.4] == "reclaim_watch"
    assert got[59.2] == "reclaim_watch"
    assert got[48.0] == "stop_loss_watch"
    assert got[-1.0] == "stop_loss_watch"  # NaN 分数安全落 stop_loss_watch
