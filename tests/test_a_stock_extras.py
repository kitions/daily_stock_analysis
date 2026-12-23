# -*- coding: utf-8 -*-
"""Offline unit tests for zero-auth Tencent backups, local CYQ, and CN extras."""

from __future__ import annotations

import sys
import types
import unittest
from datetime import date
from threading import RLock
from unittest.mock import MagicMock, patch

import pandas as pd

from data_provider.a_stock_extras import (
    compute_local_cyq,
    fetch_holder_num_change,
    fetch_lockup_expiry,
    fetch_margin_trading,
    fetch_tencent_belong_boards,
    fetch_tencent_board_rankings,
    fetch_tencent_capital_flow,
    parse_ths_eps_html,
)
from data_provider.base import DataFetcherManager
from data_provider.tencent_fetcher import TencentFetcher


class _Resp:
    def __init__(self, payload, status_code=200):
        self._payload = payload
        self.status_code = status_code

    def raise_for_status(self):
        if self.status_code >= 400:
            raise RuntimeError(f"http {self.status_code}")

    def json(self):
        return self._payload


class AStockExtrasTestCase(unittest.TestCase):
    def test_tencent_capital_flow_attaches_4_tier_only_when_aligned(self):
        payload = {
            "data": {
                "historyFundFlow": {
                    "oneDayKlineList": [
                        {"date": "2026-12-19", "mainNetIn": "100"},
                        {"date": "2026-12-20", "mainNetIn": "200"},
                        {"date": "2026-12-21", "mainNetIn": "300"},
                        {"date": "2026-12-22", "mainNetIn": "400"},
                        {"date": "2026-12-23", "mainNetIn": "-500"},
                    ]
                },
                "fiveDayFundFlow": {
                    "DayMainNetInList": [{"date": "2026-12-23", "mainNetIn": "-500"}]
                },
                "todayFundFlow": {
                    "stockCode": "sz000883",
                    "mainNetIn": "-500",
                    "superFlow": "-700",
                    "bigFlow": "200",
                    "normalFlow": "300",
                    "smallFlow": "200",
                },
            }
        }
        with patch("data_provider.a_stock_extras._qq_session.get", return_value=_Resp(payload)):
            res = fetch_tencent_capital_flow("000883", days=15)
        self.assertEqual(res["stock_flow"]["main_net_inflow"], -500.0)
        self.assertEqual(res["stock_flow"]["inflow_5d"], 500.0)
        self.assertIsNone(res["stock_flow"]["inflow_10d"])
        self.assertEqual(res["stock_flow"]["super_net"], -700.0)
        self.assertEqual(res["stock_flow"]["source"], "tencent")
        self.assertIsNone(fetch_tencent_capital_flow("830799.BJ"))

    def test_tencent_board_rankings_filters_broad_themes_and_fails_closed_on_partial(self):
        partial_payload = {"code": 0, "data": {"total": 10, "rank_list": [{"code": "a", "name": "银行", "zdf": "1.2"}]}}
        with patch("data_provider.a_stock_extras._qq_session.get", return_value=_Resp(partial_payload)):
            self.assertIsNone(fetch_tencent_board_rankings("industry", 5))

        full_payload = {
            "code": 0,
            "data": {
                "total": 3,
                "rank_list": [
                    {"code": "1", "name": "昨日涨停", "zdf": "5.0", "zgb": "10/12"},
                    {"code": "2", "name": "稀土永磁", "zdf": "2.4", "zgb": "8/10"},
                    {"code": "3", "name": "印制电路板", "zdf": "-3.1", "zgb": "1/15"},
                ],
            },
        }
        with patch("data_provider.a_stock_extras._qq_session.get", return_value=_Resp(full_payload)):
            top, bottom = fetch_tencent_board_rankings("concept", 2, specific_themes=True)
        self.assertEqual([r["name"] for r in top], ["稀土永磁"])
        self.assertEqual([r["name"] for r in bottom], ["印制电路板"])

    def test_tencent_belong_boards_sorts_industry_first(self):
        payload = {
            "code": 0,
            "data": {
                "area": [{"id": "a1", "name": "湖北板块", "zdf": "0.1"}],
                "concept": [{"id": "c1", "name": "绿电", "zdf": "1.2"}],
                "plate": [{"id": "p1", "name": "电力", "zdf": "-0.5"}],
            },
        }
        with patch("data_provider.a_stock_extras._qq_session.get", return_value=_Resp(payload)):
            boards = fetch_tencent_belong_boards("000883")
        self.assertEqual([b["type"] for b in boards], ["industry", "concept", "area"])

    def test_local_cyq_handles_unsorted_input_and_invariants(self):
        dates = pd.date_range("2026-06-01", periods=20, freq="B").strftime("%Y-%m-%d").tolist()
        df = pd.DataFrame({
            "date": list(reversed(dates)),  # deliberately reversed
            "high": [10.0 + i * 0.1 for i in reversed(range(20))],
            "low": [9.5 + i * 0.1 for i in reversed(range(20))],
            "close": [9.8 + i * 0.1 for i in reversed(range(20))],
            "turn": [2.0] * 20,
        })
        chip = compute_local_cyq(df, "000883")
        self.assertIsNotNone(chip)
        self.assertEqual(chip.source, "local_cyq")
        self.assertEqual(chip.date, dates[-1])
        self.assertTrue(0.0 <= chip.profit_ratio <= 1.0)
        self.assertTrue(chip.cost_90_low <= chip.cost_70_low <= chip.cost_70_high <= chip.cost_90_high)
        self.assertGreaterEqual(chip.concentration_90, chip.concentration_70)

    def test_parse_ths_eps_html_prefers_eps_table_over_net_profit_table(self):
        html = """
        <div>单位：元 汇总--预测年报每股收益</div>
        <table>
          <tr><th>年度</th><th>预测机构数</th><th>最小值</th><th>均值</th><th>最大值</th><th>行业平均数</th></tr>
          <tr><td>2026</td><td>2</td><td>0.24</td><td>0.25</td><td>0.25</td><td>0.52</td></tr>
          <tr><td>2027</td><td>4</td><td>0.26</td><td>0.27</td><td>0.28</td><td>0.61</td></tr>
        </table>
        <div>单位：亿元 汇总--预测年报净利润</div>
        <table>
          <tr><th>年度</th><th>预测机构数</th><th>最小值</th><th>均值</th><th>最大值</th><th>行业平均数</th></tr>
          <tr><td>2026</td><td>2</td><td>16.99</td><td>17.45</td><td>17.91</td><td>57.67</td></tr>
        </table>
        """
        parsed = parse_ths_eps_html(html)
        self.assertEqual(parsed["forecasts"][0]["mean_eps"], 0.25)
        self.assertEqual(parsed["forecasts"][1]["org_count"], 4)

    def test_datacenter_parsers_lockup_holders_margin(self):
        with patch("data_provider.a_stock_extras._eastmoney_datacenter") as mock_dc:
            mock_dc.return_value = [
                {"FREE_DATE": "2027-01-15 00:00:00", "FREE_SHARES_TYPE": "定增", "FREE_SHARES": 100.0, "ABLE_FREE_SHARES": 80.0, "FREE_RATIO": 0.025}
            ]
            lockup = fetch_lockup_expiry("000883", reference_date=date(2026, 12, 23))
            self.assertEqual(lockup["upcoming_count"], 1)
            self.assertEqual(lockup["upcoming"][0]["ratio_pct"], 2.5)

            mock_dc.return_value = [
                {"END_DATE": "2026-09-30", "HOLDER_NUM": 73112, "HOLDER_NUM_CHANGE": -1690, "HOLDER_NUM_RATIO": -2.26, "AVG_HOLD_NUM": 96829.35}
            ]
            holders = fetch_holder_num_change("000883")
            self.assertEqual(holders["holder_num"], 73112)
            self.assertEqual(holders["avg_free_shares"], 96829.35)

            mock_dc.return_value = [
                {"DATE": "2026-12-22", "RZYE": 303684276, "RZMRE": 4840469, "RQYE": 8855520, "RZYEZB": 1.03},
                {"DATE": "2026-12-21", "RZYE": 302445490},
            ]
            margin = fetch_margin_trading("000883")
            self.assertEqual(margin["margin_balance_delta"], 1238786.0)

    def test_base_prefers_local_cyq_and_analyzer_renders_extras(self):
        fake_np = types.ModuleType("newspaper")
        fake_np.Article = MagicMock
        fake_np.Config = MagicMock
        with patch.dict(sys.modules, {"newspaper": fake_np} if "newspaper" not in sys.modules else {}):
            from src.analyzer import GeminiAnalyzer

        manager = DataFetcherManager.__new__(DataFetcherManager)
        manager._fetchers_lock = RLock()
        ak_stub = MagicMock()
        ak_stub.name = "AkshareFetcher"
        ak_stub.get_chip_distribution.return_value = None
        tx_stub = TencentFetcher()
        tx_stub.get_chip_distribution = MagicMock(return_value=compute_local_cyq(pd.DataFrame({
            "date": pd.date_range("2026-06-01", periods=15, freq="B").strftime("%Y-%m-%d").tolist(),
            "high": [5.0] * 15,
            "low": [4.5] * 15,
            "close": [4.8] * 15,
            "turn": [2.0] * 15,
        }), "000883"))
        manager._fetchers = [ak_stub, tx_stub]
        manager._fetchers_by_name = {"AkshareFetcher": ak_stub, "TencentFetcher": tx_stub}
        manager._call_fetcher_method = lambda f, m, *args, **kwargs: getattr(f, m)(*args, **kwargs)
        with patch("src.config.get_config") as mock_cfg:
            mock_cfg.return_value.enable_chip_distribution = True
            chip = manager.get_chip_distribution("000883")
        self.assertEqual(chip.source, "local_cyq")
        ak_stub.get_chip_distribution.assert_not_called()

        analyzer = GeminiAnalyzer.__new__(GeminiAnalyzer)
        prompt = analyzer._format_prompt({
            "code": "000883",
            "name": "湖北能源",
            "date": "2026-12-23",
            "today": {"close": 4.5, "open": 4.56, "high": 4.59, "low": 4.5, "pct_chg": -1.32},
            "fundamental_context": {
                "extras": {
                    "lockup_expiry": {"window_days": 90, "upcoming_count": 1, "upcoming": [{"date": "2027-01-15", "type": "定增", "able_shares_wan": 80.0, "ratio_pct": 2.5}]},
                    "holder_num": {"date": "2026-09-30", "holder_num": 73112, "change_ratio_pct": -2.26, "avg_free_shares": 96829.35},
                    "margin_trading": {"date": "2026-12-22", "margin_balance": 303684276.0, "margin_balance_delta": -1238786.0, "short_balance": 8855520.0},
                    "eps_forecast": {"forecasts": [{"year": "2026", "org_count": 2, "mean_eps": 0.25}]},
                }
            },
        }, "湖北能源")
        self.assertIn("筹码排雷与一致预期", prompt)
        self.assertIn("未来90天限售解禁", prompt)
        self.assertIn("2.50%", prompt)
        self.assertIn("73,112 户", prompt)
        self.assertIn("-123.88 万元", prompt)
        self.assertIn("0.25(2家)", prompt)
        self.assertIn("机构覆盖<3家", prompt)


if __name__ == "__main__":
    unittest.main()
