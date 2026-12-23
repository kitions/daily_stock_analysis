# -*- coding: utf-8 -*-
"""Offline unit tests for local virtual paper-trading service."""

from __future__ import annotations

import os
import tempfile
import unittest
from datetime import date
from unittest.mock import patch

from src.config import Config
from src.services.paper_trading_service import PaperTradingConfig, PaperTradingService
from src.services.portfolio_service import PortfolioService
from src.storage import DatabaseManager


class _FakeSignalService:
    def __init__(self, signals):
        self._signals = signals

    def get_latest_active(self, *, stock_code, market="cn", limit=1):
        sig = self._signals.get(stock_code)
        return {"items": [sig] if sig else [], "total": 1 if sig else 0}


class PaperTradingServiceTestCase(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self._db_path = os.path.join(self._tmp.name, "test.db")
        self._prev_db_path = os.environ.get("DATABASE_PATH")
        os.environ["DATABASE_PATH"] = self._db_path
        Config.reset_instance()
        DatabaseManager.reset_instance()
        self.db = DatabaseManager.get_instance()
        self.portfolio = PortfolioService()

    def tearDown(self):
        DatabaseManager.reset_instance()
        Config.reset_instance()
        if self._prev_db_path is None:
            os.environ.pop("DATABASE_PATH", None)
        else:
            os.environ["DATABASE_PATH"] = self._prev_db_path
        self._tmp.cleanup()

    def test_ensure_account_is_idempotent(self):
        svc = PaperTradingService(
            config=PaperTradingConfig(initial_cash=100000.0),
            portfolio_service=self.portfolio,
            signal_service=_FakeSignalService({}),
        )
        a1 = svc.ensure_account(as_of=date(2026, 12, 22))
        a2 = svc.ensure_account(as_of=date(2026, 12, 22))
        self.assertEqual(a1["id"], a2["id"])
        snap = self.portfolio.get_portfolio_snapshot(
            account_id=int(a1["id"]), as_of=date(2026, 12, 22), include_realtime=False
        )
        self.assertEqual(snap["total_cash"], 100000.0)
        self.assertEqual(snap["total_equity"], 100000.0)

    def test_probe_buy_t_plus_one_and_stop_loss_sell(self):
        signals_day1 = {
            "000883": {
                "action": "watch",
                "score": 62,
                "entry_high": 4.60,
                "stop_loss": 4.40,
                "target_price": 5.00,
                "evidence": {"current_price": 4.55},
                "created_at": "2026-12-22 10:10:00",
            },
            "002415": {
                "action": "watch",
                "score": 64,
                "entry_high": 30.00,  # price > entry_high -> must not chase
                "stop_loss": 28.00,
                "target_price": 35.00,
            },
            "512170": {
                "action": "hold",
                "score": 55,
                "entry_high": 0.40,
                "stop_loss": 0.34,
                "target_price": 0.42,
            },
        }
        prices_day1 = {"000883": 4.55, "002415": 31.00, "512170": 0.36}
        svc_day1 = PaperTradingService(
            config=PaperTradingConfig(initial_cash=100000.0),
            portfolio_service=self.portfolio,
            signal_service=_FakeSignalService(signals_day1),
            price_provider=lambda s: prices_day1.get(s),
        )
        with patch.object(self.portfolio, "_resolve_position_price") as mock_price:
            mock_price.side_effect = lambda symbol, as_of_date, realtime_prices, include_realtime: type(
                "P", (), {
                    "price": prices_day1.get(symbol, 1.0),
                    "is_available": True,
                    "source": "mock",
                    "provider": "mock",
                    "price_date": as_of_date,
                    "is_stale": False,
                }
            )()
            res1 = svc_day1.run_daily(
                stock_codes=["000883", "002415", "512170"],
                as_of=date(2026, 12, 22),
            )
            executed_syms = [t["symbol"] for t in res1.executed]
            self.assertEqual(executed_syms, ["000883", "512170"])
            for trade in res1.executed:
                self.assertEqual(trade["side"], "buy")
                self.assertEqual(trade["quantity"] % 100, 0)
                self.assertEqual(trade["tax"], 0.0)
                self.assertGreaterEqual(trade["fee"], 5.0)

            # Same-day stop-loss must respect T+1 and NOT sell shares bought today.
            prices_day1["000883"] = 4.30
            res_same_day = svc_day1.run_daily(
                stock_codes=["000883", "512170"],
                as_of=date(2026, 12, 22),
            )
            self.assertEqual(res_same_day.executed, [])

        # Next trading day: stop-loss triggers for 000883 (stock stamp tax > 0) and take-profit for 512170 (ETF tax == 0).
        prices_day2 = {"000883": 4.30, "512170": 0.43}
        svc_day2 = PaperTradingService(
            config=PaperTradingConfig(initial_cash=100000.0),
            portfolio_service=self.portfolio,
            signal_service=_FakeSignalService(signals_day1),
            price_provider=lambda s: prices_day2.get(s),
        )
        with patch.object(self.portfolio, "_resolve_position_price") as mock_price:
            mock_price.side_effect = lambda symbol, as_of_date, realtime_prices, include_realtime: type(
                "P", (), {
                    "price": prices_day2.get(symbol, 1.0),
                    "is_available": True,
                    "source": "mock",
                    "provider": "mock",
                    "price_date": as_of_date,
                    "is_stale": False,
                }
            )()
            res2 = svc_day2.run_daily(
                stock_codes=["000883", "512170"],
                as_of=date(2026, 12, 23),
            )
        sells = {t["symbol"]: t for t in res2.executed if t["side"] == "sell"}
        self.assertIn("000883", sells)
        self.assertEqual(sells["000883"]["reason_tag"], "stop_loss")
        self.assertGreater(sells["000883"]["tax"], 0.0)
        self.assertIn("512170", sells)
        self.assertEqual(sells["512170"]["reason_tag"], "take_profit")
        self.assertEqual(sells["512170"]["tax"], 0.0)

    def test_dry_run_writes_no_trades_and_weekend_skips(self):
        signals = {
            "000883": {
                "action": "buy",
                "score": 80,
                "entry_high": 5.0,
                "stop_loss": 4.4,
                "target_price": 5.5,
            }
        }
        svc = PaperTradingService(
            config=PaperTradingConfig(initial_cash=100000.0),
            portfolio_service=self.portfolio,
            signal_service=_FakeSignalService(signals),
            price_provider=lambda s: 4.5,
        )
        dry = svc.run_daily(stock_codes=["000883"], as_of=date(2026, 12, 22), dry_run=True)
        self.assertEqual(dry.account_id, 0)
        self.assertEqual(len(dry.planned), 1)
        self.assertEqual(len(dry.executed), 0)
        self.assertEqual(self.portfolio.list_accounts(include_inactive=True), [])

        wk = svc.run_daily(stock_codes=["000883"], as_of=date(2026, 12, 20))
        self.assertEqual(wk.skipped_reason, "weekend")
        self.assertEqual(wk.executed, [])

        with patch("src.core.trading_calendar.is_market_open", return_value=False):
            hol = svc.run_daily(stock_codes=["000883"], as_of=date(2026, 12, 22))
        self.assertEqual(hol.skipped_reason, "market_closed")
        self.assertEqual(hol.executed, [])

    def test_non_finite_price_and_bounds_are_rejected(self):
        signals = {
            "000883": {
                "action": "buy",
                "score": 80,
                "stop_loss": float("nan"),
                "target_price": float("inf"),
            }
        }
        svc = PaperTradingService(
            config=PaperTradingConfig(initial_cash=100000.0),
            portfolio_service=self.portfolio,
            signal_service=_FakeSignalService(signals),
            price_provider=lambda s: float("inf"),
        )
        res = svc.run_daily(stock_codes=["000883"], as_of=date(2026, 12, 22), dry_run=True)
        self.assertEqual(res.planned, [])
        self.assertEqual(res.skipped_symbols, [{"symbol": "000883", "reason": "no_price"}])


if __name__ == "__main__":
    unittest.main()
