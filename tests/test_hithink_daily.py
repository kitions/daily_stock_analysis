# -*- coding: utf-8 -*-
"""Offline tests for the optional HiThink A-share and ETF data source."""

import logging
import os
import sys
import tempfile
import types
import unittest
from datetime import date
from threading import RLock
from unittest.mock import MagicMock, patch

import pandas as pd

from data_provider.base import STANDARD_COLUMNS, BaseFetcher, DataFetchError, DataFetcherManager
from data_provider.hithink_fetcher import HiThinkFetcher
from data_provider.realtime_types import RealtimeSource
from src.config import Config, get_config
from src.services.data_capability_service import DataCapabilityService
from src.storage import DatabaseManager


class _Response:
    def __init__(self, payload, status_code=200):
        self.status_code = status_code
        self._payload = payload

    def json(self):
        return self._payload


class _StubFetcher(BaseFetcher):
    def __init__(self, name, priority, frame=None, error=None):
        self.name = name
        self.priority = priority
        self._frame = frame if frame is not None else pd.DataFrame()
        self._error = error
        self.calls = 0

    def _fetch_raw_data(self, stock_code, start_date, end_date):
        self.calls += 1
        if self._error is not None:
            raise self._error
        return self._frame.copy()

    def _normalize_data(self, df, stock_code):
        if df is None or df.empty:
            return pd.DataFrame(columns=STANDARD_COLUMNS)
        return df


def _bar(day, close=10.0, volume=100):
    return {
        "date_ms": HiThinkFetcher._date_to_ms(day),
        "open_price": close,
        "high_price": close,
        "low_price": close,
        "close_price": close,
        "volume": volume,
        "turnover": close * volume,
    }


def _payload(bars):
    return {"code": 0, "data": {"item": bars, "interval": "1d", "adjust": "none"}}


class HiThinkDailySourceTestCase(unittest.TestCase):
    def setUp(self):
        self._previous_key = getattr(get_config(), "hithink_finance_api_key", None)
        self._previous_priority = getattr(get_config(), "hithink_priority", 100)
        self._previous_realtime_priority = getattr(get_config(), "realtime_source_priority", None)
        self._previous_prefetch = getattr(get_config(), "prefetch_realtime_quotes", None)
        os.environ.pop("HITHINK_FINANCE_API_KEY", None)
        os.environ.pop("HITHINK_PRIORITY", None)
        DataFetcherManager.reset_daily_source_health()

    def tearDown(self):
        DataFetcherManager.reset_daily_source_health()
        get_config().hithink_finance_api_key = self._previous_key
        get_config().hithink_priority = self._previous_priority
        if self._previous_realtime_priority is not None:
            get_config().realtime_source_priority = self._previous_realtime_priority
        if self._previous_prefetch is not None:
            get_config().prefetch_realtime_quotes = self._previous_prefetch
        Config.reset_instance()

    def test_missing_key_does_not_register_fetcher(self):
        get_config().hithink_finance_api_key = "   "
        manager = DataFetcherManager()

        self.assertNotIn("HiThinkFetcher", [fetcher.name for fetcher in manager._fetchers])
        self.assertNotIn("HiThinkFetcher", DataFetcherManager._CN_INDEX_DAILY_SOURCE_ORDER)

    def test_configured_key_registers_with_default_priority_and_capabilities(self):
        get_config().hithink_finance_api_key = "unit-test-key"
        get_config().hithink_priority = 100
        manager = DataFetcherManager()
        fetcher = next(item for item in manager._fetchers if item.name == "HiThinkFetcher")

        self.assertEqual(fetcher.priority, 100)
        self.assertEqual(fetcher.kline_adjust, "none")
        self.assertEqual(fetcher.timeout, 15.0)
        self.assertIn("get_realtime_quote", HiThinkFetcher.__dict__)
        self.assertIn("prefetch_realtime_quotes", HiThinkFetcher.__dict__)
        self.assertIn("get_stock_name", HiThinkFetcher.__dict__)
        self.assertIn("get_main_indices", HiThinkFetcher.__dict__)
        self.assertIn("get_belong_board", HiThinkFetcher.__dict__)
        self.assertIn("get_hot_stocks", HiThinkFetcher.__dict__)
        self.assertIn("get_limit_up_pool", HiThinkFetcher.__dict__)
        self.assertIn("get_dragon_tiger_list", HiThinkFetcher.__dict__)
        self.assertIn("get_financial_indicators", HiThinkFetcher.__dict__)
        self.assertNotIn("prefetch_daily_klines", HiThinkFetcher.__dict__)
        self.assertNotIn("get_index_daily_data", HiThinkFetcher.__dict__)

    def test_configured_priority_orders_hithink_in_manager(self):
        get_config().hithink_finance_api_key = "unit-test-key"
        get_config().hithink_priority = 0
        manager = DataFetcherManager()
        fetcher = next(item for item in manager._fetchers if item.name == "HiThinkFetcher")
        tencent = next(item for item in manager._fetchers if item.name == "TencentFetcher")

        self.assertEqual(fetcher.priority, 0)
        self.assertLess(manager._fetchers.index(fetcher), manager._fetchers.index(tencent))

    def test_market_support_is_cn_only(self):
        fetcher = HiThinkFetcher("unit-test-key", retry_backoff=0)
        manager = DataFetcherManager(fetchers=[fetcher, _StubFetcher("Stub", 0)])

        cn_names = [item.name for item in manager._filter_daily_fetchers_for_market(manager._fetchers, "cn")]
        hk_names = [item.name for item in manager._filter_daily_fetchers_for_market(manager._fetchers, "hk")]
        us_names = [item.name for item in manager._filter_daily_fetchers_for_market(manager._fetchers, "us")]

        self.assertIn("HiThinkFetcher", cn_names)
        self.assertNotIn("HiThinkFetcher", hk_names)
        self.assertNotIn("HiThinkFetcher", us_names)

    def test_historical_request_uses_single_unadjusted_endpoint(self):
        fetcher = HiThinkFetcher("unit-test-key", retry_backoff=0)
        calls = []
        records = []

        class _ListHandler(logging.Handler):
            def emit(self, record):
                records.append(record.getMessage())

        handler = _ListHandler()
        logger = logging.getLogger("data_provider.hithink_fetcher")
        logger.addHandler(handler)
        try:
            with patch("data_provider.hithink_fetcher.requests.get", side_effect=self._capture(calls, [_Response(_payload([
                _bar("2024-01-02", 10),
                _bar("2024-01-03", 11),
                _bar("2024-01-04", 12),
            ]))])):
                frame = fetcher.get_daily_data("600519", start_date="2024-01-02", end_date="2024-01-04")
                fetcher.get_daily_data("600519", start_date="2024-01-02", end_date="2024-01-04")
        finally:
            logger.removeHandler(handler)

        self.assertEqual(len(calls), 1)
        url, params, headers, timeout = calls[0]
        self.assertTrue(url.endswith("/api/a-share/prices/historical"))
        self.assertEqual(params["thscode"], "600519.SH")
        self.assertEqual(params["interval"], "1d")
        self.assertEqual(params["adjust"], "none")
        self.assertEqual(headers["X-api-key"], "unit-test-key")
        self.assertEqual(timeout, 15.0)
        self.assertEqual(list(frame["close"]), [10.0, 11.0, 12.0])
        self.assertEqual(frame.attrs["price_adjustment"], "none")
        self.assertFalse(any("unit-test-key" in message for message in records))

    def test_zero_close_does_not_cover_the_window(self):
        fetcher = HiThinkFetcher("unit-test-key", retry_backoff=0)
        calls = []
        responses = [
            _Response(_payload([_bar("2024-01-02", 10), _bar("2024-01-03", 0), _bar("2024-01-04", 12)])),
            _Response(_payload([_bar("2024-01-02", 10), _bar("2024-01-03", 11), _bar("2024-01-04", 12)])),
        ]
        with patch("data_provider.hithink_fetcher.requests.get", side_effect=self._capture(calls, responses)):
            with self.assertRaises(DataFetchError):
                fetcher._fetch_raw_data("600519", "2024-01-02", "2024-01-04")
            fetcher._fetch_raw_data("600519", "2024-01-02", "2024-01-04")

        self.assertEqual(len(calls), 2)

    def test_later_zero_close_does_not_replace_a_stored_bar(self):
        fetcher = HiThinkFetcher("unit-test-key", retry_backoff=0)
        calls = []
        responses = [
            _Response(_payload([_bar("2024-01-02", 10), _bar("2024-01-03", 11), _bar("2024-01-04", 12)])),
            _Response(_payload([_bar("2024-01-02", 0), _bar("2024-01-05", 13)])),
        ]
        with patch("data_provider.hithink_fetcher.requests.get", side_effect=self._capture(calls, responses)):
            fetcher._fetch_raw_data("600519", "2024-01-02", "2024-01-04")
            with self.assertRaises(DataFetchError):
                fetcher._fetch_raw_data("600519", "2024-01-02", "2024-01-05")

        stored = fetcher._daily_cache[("600519.SH", "none")]
        january_second = stored[stored["date"] == "2024-01-02"]
        self.assertEqual(len(calls), 2)
        self.assertEqual(float(january_second["close_price"].iloc[0]), 10.0)
        self.assertFalse(fetcher._range_covered(
            fetcher._daily_coverage[("600519.SH", "none")],
            "2024-01-02",
            "2024-01-05",
        ))

    def test_non_a_share_targets_do_not_call_http(self):
        fetcher = HiThinkFetcher("unit-test-key", retry_backoff=0)
        with patch("data_provider.hithink_fetcher.requests.get") as get:
            for code in ("00700", "AAPL", "sh000001"):
                with self.assertRaises(DataFetchError):
                    fetcher._fetch_raw_data(code, "2024-01-02", "2024-01-04")
                with self.assertRaises(DataFetchError):
                    fetcher.get_realtime_quote(code)
                self.assertIsNone(fetcher.get_stock_name(code))
        get.assert_not_called()

    def test_permission_denial_cools_daily_data_only(self):
        fetcher = HiThinkFetcher("unit-test-key", retry_backoff=0)
        calls = []
        with patch(
            "data_provider.hithink_fetcher.requests.get",
            side_effect=self._capture(calls, [_Response({"code": 2003, "message": "denied"})]),
        ):
            with self.assertRaises(DataFetchError):
                fetcher._fetch_raw_data("600519", "2024-01-02", "2024-01-04")
            with self.assertRaises(DataFetchError):
                fetcher._fetch_raw_data("600519", "2024-01-02", "2024-01-04")

        self.assertEqual(len(calls), 1)
        self.assertTrue(fetcher.is_available())
        self.assertFalse(fetcher.is_available("daily_data"))

    def test_rate_limit_cools_the_fetcher(self):
        fetcher = HiThinkFetcher("unit-test-key", retry_backoff=0)
        calls = []
        with patch(
            "data_provider.hithink_fetcher.requests.get",
            side_effect=self._capture(calls, [_Response({}, status_code=429)]),
        ):
            with self.assertRaises(DataFetchError):
                fetcher._fetch_raw_data("600519", "2024-01-02", "2024-01-04")
            with self.assertRaises(DataFetchError):
                fetcher._fetch_raw_data("600519", "2024-01-02", "2024-01-04")

        self.assertEqual(len(calls), 3)
        self.assertFalse(fetcher.is_available())

    def test_recovered_rate_limit_leaves_the_next_request_available(self):
        fetcher = HiThinkFetcher("unit-test-key", retry_backoff=0)
        calls = []
        bars = [_bar("2024-01-02", 10), _bar("2024-01-03", 11), _bar("2024-01-04", 12)]
        responses = [
            _Response({}, status_code=429),
            _Response(_payload(bars)),
            _Response({"code": 4001, "message": "rate limit"}),
            _Response(_payload([_bar("2024-01-02", 9)])),
        ]
        with patch(
            "data_provider.hithink_fetcher.requests.get",
            side_effect=self._capture(calls, responses),
        ):
            first = fetcher.get_daily_data("600519", start_date="2024-01-02", end_date="2024-01-04")
            self.assertTrue(fetcher.is_available("daily_data"))
            second = fetcher._fetch_raw_data("000001", "2024-01-02", "2024-01-02")

        self.assertEqual(len(calls), 4)
        self.assertEqual(list(first["close"]), [10.0, 11.0, 12.0])
        self.assertEqual(float(second["close_price"].iloc[0]), 9.0)
        self.assertTrue(fetcher.is_available())

    def test_manager_uses_hithink_only_after_an_earlier_failure(self):
        failing = _StubFetcher("FailingFetcher", 0, error=DataFetchError("upstream failed"))
        hithink = HiThinkFetcher("unit-test-key", retry_backoff=0)
        with patch(
            "data_provider.hithink_fetcher.requests.get",
            return_value=_Response(_payload([
                _bar("2024-01-02", 10),
                _bar("2024-01-03", 11),
                _bar("2024-01-04", 12),
            ])),
        ):
            frame, source = DataFetcherManager(fetchers=[failing, hithink]).get_daily_data(
                "600519",
                start_date="2024-01-02",
                end_date="2024-01-04",
            )

        self.assertEqual(source, "HiThinkFetcher")
        self.assertEqual(len(frame), 3)
        self.assertEqual(failing.calls, 1)

    def test_hithink_failure_does_not_stop_the_next_fetcher(self):
        hithink = HiThinkFetcher("unit-test-key", retry_backoff=0)
        fallback = _StubFetcher(
            "FallbackFetcher",
            101,
            frame=pd.DataFrame({
                "date": ["2024-01-02"],
                "open": [9.0],
                "high": [10.0],
                "low": [8.0],
                "close": [10.0],
                "volume": [100],
                "amount": [1000],
                "pct_chg": [0.0],
            }),
        )
        with patch(
            "data_provider.hithink_fetcher.requests.get",
            return_value=_Response({"code": 2001, "message": "auth"}),
        ):
            frame, source = DataFetcherManager(fetchers=[hithink, fallback]).get_daily_data(
                "600519",
                start_date="2024-01-02",
                end_date="2024-01-04",
            )

        self.assertEqual(source, "FallbackFetcher")
        self.assertEqual(len(frame), 1)
        self.assertEqual(fallback.calls, 1)

    def test_unsupported_target_rejection_does_not_open_the_daily_circuit(self):
        hithink = HiThinkFetcher("unit-test-key", retry_backoff=0)
        calls = []
        with patch(
            "data_provider.hithink_fetcher.requests.get",
            side_effect=self._capture(calls, [_Response(_payload([
                _bar("2024-01-02", 10),
                _bar("2024-01-03", 11),
                _bar("2024-01-04", 12),
            ]))]),
        ):
            manager = DataFetcherManager(fetchers=[hithink])
            for code in ("00700", "AAPL"):
                with self.assertRaises(DataFetchError):
                    manager.get_daily_data(code, start_date="2024-01-02", end_date="2024-01-04")
            index_frame, index_source = manager.get_daily_data(
                "sh000001",
                start_date="2024-01-02",
                end_date="2024-01-04",
            )
            self.assertTrue(index_frame.empty)
            self.assertEqual(index_source, "")
            frame, source = manager.get_daily_data(
                "600519",
                start_date="2024-01-02",
                end_date="2024-01-04",
            )

        self.assertEqual(len(calls), 1)
        self.assertEqual(source, "HiThinkFetcher")
        self.assertEqual(list(frame["close"]), [10.0, 11.0, 12.0])

    def test_interior_zero_close_falls_through_to_the_next_source(self):
        hithink = HiThinkFetcher("unit-test-key", retry_backoff=0)
        fallback = _StubFetcher(
            "FallbackFetcher",
            101,
            frame=pd.DataFrame({
                "date": ["2024-01-02", "2024-01-03", "2024-01-04"],
                "open": [10.0, 11.0, 12.0],
                "high": [10.0, 11.0, 12.0],
                "low": [10.0, 11.0, 12.0],
                "close": [10.0, 11.0, 12.0],
                "volume": [100, 100, 100],
                "amount": [1000, 1100, 1200],
                "pct_chg": [0.0, 10.0, 9.09],
            }),
        )
        with patch(
            "data_provider.hithink_fetcher.requests.get",
            return_value=_Response(_payload([
                _bar("2024-01-02", 10),
                _bar("2024-01-03", 0),
                _bar("2024-01-04", 12),
            ])),
        ):
            frame, source = DataFetcherManager(fetchers=[hithink, fallback]).get_daily_data(
                "600519",
                start_date="2024-01-02",
                end_date="2024-01-04",
            )

        self.assertEqual(source, "FallbackFetcher")
        self.assertEqual(list(frame["close"]), [10.0, 11.0, 12.0])
        self.assertNotAlmostEqual(float(frame["pct_chg"].iloc[-1]), 20.0, places=3)

    def test_omitted_trading_day_falls_through_to_the_next_source(self):
        hithink = HiThinkFetcher("unit-test-key", retry_backoff=0)
        fallback = _StubFetcher(
            "FallbackFetcher",
            101,
            frame=pd.DataFrame({
                "date": ["2024-01-02", "2024-01-03", "2024-01-04"],
                "open": [10.0, 11.0, 12.0],
                "high": [10.0, 11.0, 12.0],
                "low": [10.0, 11.0, 12.0],
                "close": [10.0, 11.0, 12.0],
                "volume": [100, 100, 100],
                "amount": [1000, 1100, 1200],
                "pct_chg": [0.0, 10.0, 9.09],
            }),
        )
        sessions = pd.to_datetime(["2024-01-02", "2024-01-03", "2024-01-04"])
        with patch("src.core.trading_calendar.get_trading_dates", return_value=sessions), patch(
            "data_provider.hithink_fetcher.requests.get",
            return_value=_Response(_payload([
                _bar("2024-01-02", 10),
                _bar("2024-01-04", 12),
            ])),
        ):
            frame, source = DataFetcherManager(fetchers=[hithink, fallback]).get_daily_data(
                "600519",
                start_date="2024-01-02",
                end_date="2024-01-04",
            )

        self.assertEqual(source, "FallbackFetcher")
        self.assertEqual(list(frame["close"]), [10.0, 11.0, 12.0])
        self.assertAlmostEqual(float(frame["pct_chg"].iloc[-1]), 9.09, places=2)

    def test_statutory_closure_is_not_a_missing_trading_day(self):
        fetcher = HiThinkFetcher("unit-test-key", retry_backoff=0)
        sessions = pd.to_datetime(["2024-01-02", "2024-01-04"])
        with patch("src.core.trading_calendar.get_trading_dates", return_value=sessions), patch(
            "data_provider.hithink_fetcher.requests.get",
            return_value=_Response(_payload([
                _bar("2024-01-02", 10),
                _bar("2024-01-04", 12),
            ])),
        ):
            frame = fetcher.get_daily_data("600519", start_date="2024-01-02", end_date="2024-01-04")

        self.assertEqual(list(frame["close"]), [10.0, 12.0])
        self.assertAlmostEqual(float(frame["pct_chg"].iloc[-1]), 20.0, places=3)

    def test_hithink_does_not_overwrite_existing_adjusted_bars(self):
        temp_dir = tempfile.TemporaryDirectory()
        previous_db = os.environ.get("DATABASE_PATH")
        os.environ["DATABASE_PATH"] = os.path.join(temp_dir.name, "hithink.db")
        Config.reset_instance()
        DatabaseManager.reset_instance()
        try:
            db = DatabaseManager.get_instance()
            existing = pd.DataFrame([{
                "date": date(2024, 1, 2),
                "open": 100.0,
                "high": 100.0,
                "low": 100.0,
                "close": 100.0,
                "volume": 1,
                "amount": 1,
                "pct_chg": 0.0,
            }])
            incoming = pd.DataFrame([{
                "date": date(2024, 1, 3),
                "open": 2.0,
                "high": 2.0,
                "low": 2.0,
                "close": 2.0,
                "volume": 2,
                "amount": 2,
                "pct_chg": 0.0,
            }])
            db.save_daily_data(existing, "600519", data_source="TencentFetcher")
            saved = db.save_daily_data(incoming, "600519", data_source="HiThinkFetcher")
            stored = db.get_latest_data("600519", days=10)
            self.assertEqual(saved, 0)
            self.assertEqual(len(stored), 1)
            self.assertEqual(stored[0].data_source, "TencentFetcher")
            self.assertEqual(stored[0].close, 100.0)

            first_fill = db.save_daily_data(incoming, "000001", data_source="HiThinkFetcher")
            updated = incoming.copy()
            updated["close"] = 3.0
            second_fill = db.save_daily_data(updated, "000001", data_source="HiThinkFetcher")
            hithink_rows = db.get_latest_data("000001", days=5)
            self.assertEqual(first_fill, 1)
            self.assertEqual(second_fill, 0)
            self.assertEqual(hithink_rows[0].data_source, "HiThinkFetcher")
            self.assertEqual(hithink_rows[0].close, 3.0)
        finally:
            DatabaseManager.reset_instance()
            if previous_db is None:
                os.environ.pop("DATABASE_PATH", None)
            else:
                os.environ["DATABASE_PATH"] = previous_db
            Config.reset_instance()
            temp_dir.cleanup()

    def test_capability_overview_reports_hithink_cn_daily_and_realtime(self):
        get_config().hithink_finance_api_key = "unit-test-key"
        manager = DataFetcherManager(fetchers=[HiThinkFetcher("unit-test-key", retry_backoff=0)])
        overview = DataCapabilityService(config=get_config(), fetcher_manager=manager).get_overview()
        providers = {item["name"]: item for item in overview["providers"]}
        generic = next(item for item in overview["priorities"] if item["scenario"] == "daily.generic")
        daily = next(item for item in overview["datasets"] if item["dataset"] == "kline.daily")

        self.assertIn("hithink", providers)
        self.assertTrue(providers["hithink"]["configured"])
        self.assertEqual(providers["hithink"]["dataset_markets"]["kline.daily"], ["cn"])
        self.assertEqual(providers["hithink"]["dataset_markets"]["quote.realtime"], ["cn"])
        self.assertIn("hithink", generic["providers"])
        self.assertNotIn("hithinkfetcher", generic["providers"])
        self.assertNotIn("unknown_source:hithinkfetcher", generic["warnings"])
        self.assertEqual(daily["coverage"]["markets"]["cn"]["source"], "hithink")
        for market in ("hk", "us", "jp", "kr", "tw", "au"):
            coverage = daily["coverage"]["markets"][market]
            self.assertNotEqual(coverage["source"], "hithink")
            self.assertNotIn("hithink", coverage["fallback_from"])
            self.assertFalse(any("hithink" in warning for warning in coverage["warnings"]))

    def test_config_loads_hithink_key_and_priority(self):
        with patch("src.config.setup_env"), patch.object(Config, "_parse_litellm_yaml", return_value=[]):
            with patch.dict(
                os.environ,
                {"HITHINK_FINANCE_API_KEY": "unit-test-key", "HITHINK_PRIORITY": "1"},
                clear=True,
            ):
                configured = Config._load_from_env()
            with patch.dict(os.environ, {"HITHINK_FINANCE_API_KEY": "unit-test-key"}, clear=True):
                default_priority = Config._load_from_env()
            with patch.dict(os.environ, {}, clear=True):
                missing = Config._load_from_env()

        self.assertEqual(configured.hithink_finance_api_key, "unit-test-key")
        self.assertEqual(configured.hithink_priority, 1)
        self.assertEqual(default_priority.hithink_priority, 100)
        self.assertNotIn("hithink", default_priority.realtime_source_priority)
        self.assertIsNone(missing.hithink_finance_api_key)
        self.assertEqual(missing.hithink_priority, 100)

    def test_etf_daily_uses_forward_adjusted_fund_endpoint_and_separate_cache(self):
        fetcher = HiThinkFetcher("unit-test-key", retry_backoff=0)
        calls = []
        responses = [
            _Response({
                "code": 0,
                "data": {
                    "thscode": "512170.SH",
                    "interval": "1d",
                    "adjust": None,
                    "item": [
                        _bar("2024-01-02", 0.31, 10000),
                        _bar("2024-01-03", 0.32, 12000),
                        _bar("2024-01-04", 0.33, 11000),
                    ],
                },
            }),
        ]
        with patch("data_provider.hithink_fetcher.requests.get", side_effect=self._capture(calls, responses)):
            frame = fetcher.get_daily_data("512170", start_date="2024-01-02", end_date="2024-01-04")
            fetcher.get_daily_data("512170", start_date="2024-01-02", end_date="2024-01-04")

        self.assertEqual(len(calls), 1)
        url, params, headers, _timeout = calls[0]
        self.assertTrue(url.endswith("/api/fund/market/historical"))
        self.assertEqual(params["thscode"], "512170.SH")
        self.assertEqual(params["interval"], "1d")
        self.assertNotIn("adjust", params)
        self.assertEqual(headers["X-api-key"], "unit-test-key")
        self.assertEqual(list(frame["close"]), [0.31, 0.32, 0.33])
        self.assertEqual(frame.attrs["price_adjustment"], "forward")
        self.assertIn(("512170.SH", "forward"), fetcher._daily_cache)
        self.assertNotIn(("512170.SH", "none"), fetcher._daily_cache)

    def test_etf_permission_denial_does_not_cool_stock_daily(self):
        fetcher = HiThinkFetcher("unit-test-key", retry_backoff=0)
        calls = []
        with patch(
            "data_provider.hithink_fetcher.requests.get",
            side_effect=self._capture(calls, [_Response({"code": 2003, "message": "denied"})]),
        ):
            with self.assertRaises(DataFetchError):
                fetcher._fetch_raw_data("512170", "2024-01-02", "2024-01-04")

        self.assertTrue(fetcher.is_available())
        self.assertTrue(fetcher.is_available("daily_data"))
        self.assertFalse(fetcher.is_available("etf_daily"))

    def test_stock_realtime_quote_enriches_with_valuation_and_caches(self):
        fetcher = HiThinkFetcher("unit-test-key", retry_backoff=0)
        calls = []
        responses = [
            _Response({
                "code": 0,
                "data": {
                    "timestamp": 1784275991000,
                    "total": 1,
                    "item": [{
                        "thscode": "600519.SH",
                        "ticker": "600519",
                        "volume": 3098875,
                        "turnover": 3937375200,
                        "last_price": 1277.8,
                        "price_change": 21.8,
                        "price_change_ratio_pct": 1.74,
                        "open_price": 1252.08,
                        "high_price": 1282.0,
                        "low_price": 1250.21,
                        "prev_price": 1256.0,
                    }],
                },
            }),
            _Response({
                "code": 0,
                "data": {
                    "timestamp": 1784736000000,
                    "total": 1,
                    "item": [{
                        "thscode": "600519.SH",
                        "ticker": "600519",
                        "name": "贵州茅台",
                        "pe_ttm": 21.3567,
                        "pe_mrq": 20.8841,
                        "pb_mrq": 7.1532,
                        "ps_ttm": 10.3284,
                        "pcf_ttm": 19.7716,
                    }],
                },
            }),
        ]
        with patch("data_provider.hithink_fetcher.requests.get", side_effect=self._capture(calls, responses)):
            first = fetcher.get_realtime_quote("600519")
            first.price = 1.0  # ensure cache returns defensive copy
            second = fetcher.get_realtime_quote("600519")

        self.assertEqual(len(calls), 2)
        self.assertTrue(calls[0][0].endswith("/api/a-share/prices/snapshot"))
        self.assertEqual(calls[0][1]["thscodes"], "600519.SH")
        self.assertTrue(calls[1][0].endswith("/api/a-share/valuations/snapshot"))
        self.assertEqual(calls[1][1]["thscodes"], "600519.SH")
        self.assertEqual(second.source, RealtimeSource.HITHINK)
        self.assertEqual(second.quote_type, "EQUITY")
        self.assertEqual(second.name, "贵州茅台")
        self.assertEqual(second.price, 1277.8)
        self.assertEqual(second.volume, 3098875)
        self.assertEqual(second.amount, 3937375200.0)
        self.assertAlmostEqual(second.pe_ratio, 21.3567, places=4)
        self.assertAlmostEqual(second.pb_ratio, 7.1532, places=4)
        self.assertIsNotNone(second.provider_timestamp)

    def test_valuation_failure_is_fail_open_for_stock_quote(self):
        fetcher = HiThinkFetcher("unit-test-key", retry_backoff=0)
        calls = []
        responses = [
            _Response({
                "code": 0,
                "data": {
                    "timestamp": 1784275991000,
                    "item": [{
                        "thscode": "000883.SZ",
                        "ticker": "000883",
                        "volume": 100000,
                        "turnover": 458000,
                        "last_price": 4.58,
                        "price_change": 0.0,
                        "price_change_ratio_pct": 0.0,
                        "open_price": 4.58,
                        "high_price": 4.60,
                        "low_price": 4.55,
                        "prev_price": 4.58,
                    }],
                },
            }),
            _Response({"code": 2003, "message": "denied"}),
        ]
        with patch("data_provider.hithink_fetcher.requests.get", side_effect=self._capture(calls, responses)):
            quote = fetcher.get_realtime_quote("000883")

        self.assertEqual(quote.price, 4.58)
        self.assertIsNone(quote.pe_ratio)
        self.assertIsNone(quote.pb_ratio)
        self.assertTrue(fetcher.is_available("realtime_quote"))
        self.assertFalse(fetcher.is_available("valuation"))

    def test_etf_realtime_quote_uses_singular_thscode_param(self):
        fetcher = HiThinkFetcher("unit-test-key", retry_backoff=0)
        calls = []
        responses = [
            _Response({
                "code": 0,
                "data": {
                    "timestamp": 1784210584000,
                    "item": [{
                        "thscode": "512170.SH",
                        "ticker": "512170",
                        "last_price": 0.345,
                        "open_price": 0.342,
                        "high_price": 0.349,
                        "low_price": 0.340,
                        "prev_price": 0.341,
                        "price_change_ratio_pct": 1.17,
                        "price_change": 0.004,
                        "volume": 12345600,
                        "turnover": 4259232,
                        "price_amplitude_ratio_pct": 2.64,
                        "turnover_ratio_pct": 3.21,
                    }],
                },
            }),
        ]
        with patch("data_provider.hithink_fetcher.requests.get", side_effect=self._capture(calls, responses)):
            quote = fetcher.get_realtime_quote("512170")

        self.assertEqual(len(calls), 1)
        self.assertTrue(calls[0][0].endswith("/api/fund/market/snapshot"))
        self.assertEqual(calls[0][1], {"thscode": "512170.SH"})
        self.assertEqual(quote.source, RealtimeSource.HITHINK)
        self.assertEqual(quote.quote_type, "ETF")
        self.assertEqual(quote.price, 0.345)
        self.assertEqual(quote.amplitude, 2.64)
        self.assertEqual(quote.turnover_rate, 3.21)
        self.assertIsNone(quote.pe_ratio)
        self.assertIsNone(quote.pb_ratio)

    def test_prefetch_realtime_quotes_groups_and_skips_unsupported(self):
        fetcher = HiThinkFetcher("unit-test-key", retry_backoff=0)
        calls = []

        def _fake_get(url, params=None, headers=None, timeout=None):
            calls.append((url, params))
            if url.endswith("/api/a-share/prices/snapshot"):
                return _Response({"code": 0, "data": {"timestamp": 1784275991000, "item": [
                    {"thscode": "000883.SZ", "ticker": "000883", "last_price": 4.58, "volume": 1000, "turnover": 4580},
                ]}})
            if url.endswith("/api/a-share/valuations/snapshot"):
                return _Response({"code": 0, "data": {"item": [
                    {"thscode": "000883.SZ", "ticker": "000883", "name": "湖北能源", "pe_ttm": 12.3, "pb_mrq": 0.9},
                ]}})
            if url.endswith("/api/fund/market/snapshot"):
                return _Response({"code": 0, "data": {"timestamp": 1784210584000, "item": [
                    {"thscode": "512170.SH", "ticker": "512170", "last_price": 0.34, "volume": 2000, "turnover": 680},
                    {"thscode": "513330.SH", "ticker": "513330", "last_price": 0.45, "volume": 3000, "turnover": 1350},
                ]}})
            raise AssertionError(f"unexpected url: {url}")

        with patch("data_provider.hithink_fetcher.requests.get", side_effect=_fake_get):
            count = fetcher.prefetch_realtime_quotes(["000883", "512170", "AAPL", "00700", "sh000001", "513330"])
            self.assertEqual(count, 3)
            self.assertEqual(fetcher.get_realtime_quote("000883").name, "湖北能源")
            self.assertEqual(fetcher.get_realtime_quote("513330").price, 0.45)

        self.assertEqual(len(calls), 3)
        self.assertEqual(calls[0][1], {"thscodes": "000883.SZ"})
        self.assertEqual(calls[2][1], {"thscode": "512170.SH,513330.SH"})

    def test_get_stock_name_uses_ticker_search_and_caches(self):
        fetcher = HiThinkFetcher("unit-test-key", retry_backoff=0)
        calls = []
        responses = [
            _Response({"code": 0, "data": {"item": [
                {"thscode": "512170.SH", "ticker": "512170", "name": "医疗ETF华宝"},
            ]}}),
        ]
        with patch("data_provider.hithink_fetcher.requests.get", side_effect=self._capture(calls, responses)):
            self.assertEqual(fetcher.get_stock_name("512170"), "医疗ETF华宝")
            self.assertEqual(fetcher.get_stock_name("512170"), "医疗ETF华宝")

        self.assertEqual(len(calls), 1)
        self.assertTrue(calls[0][0].endswith("/api/meta/tickers/search"))
        self.assertEqual(calls[0][1], {"q": "512170.SH", "asset_type": "fund-etf", "limit": 10})

    def test_daily_limited_stops_retrying_immediately(self):
        fetcher = HiThinkFetcher("unit-test-key", retry_backoff=0)
        calls = []
        with patch(
            "data_provider.hithink_fetcher.requests.get",
            side_effect=self._capture(
                calls,
                [_Response({"code": 4001, "message": "daily_limited: quota exhausted"}, status_code=429)],
            ),
        ):
            with self.assertRaises(DataFetchError):
                fetcher._fetch_raw_data("600519", "2024-01-02", "2024-01-04")

        self.assertEqual(len(calls), 1)
        self.assertFalse(fetcher.is_available())
        self.assertFalse(fetcher.is_available("realtime_quote"))

    def test_manager_realtime_and_prefetch_route_to_hithink(self):
        get_config().realtime_source_priority = "hithink,tencent"
        get_config().prefetch_realtime_quotes = True
        get_config().enable_realtime_quote = True
        hithink = HiThinkFetcher("unit-test-key", retry_backoff=0)
        manager = DataFetcherManager(fetchers=[hithink])

        def _fake_get(url, params=None, headers=None, timeout=None):
            if url.endswith("/api/a-share/prices/snapshot"):
                return _Response({"code": 0, "data": {"timestamp": 1784275991000, "item": [
                    {"thscode": "000883.SZ", "ticker": "000883", "last_price": 4.58, "volume": 1000, "turnover": 4580},
                    {"thscode": "002415.SZ", "ticker": "002415", "last_price": 35.62, "volume": 2000, "turnover": 71240},
                    {"thscode": "300226.SZ", "ticker": "300226", "last_price": 15.15, "volume": 3000, "turnover": 45450},
                ]}})
            if url.endswith("/api/a-share/valuations/snapshot"):
                return _Response({"code": 0, "data": {"item": [
                    {"thscode": "000883.SZ", "ticker": "000883", "name": "湖北能源", "pe_ttm": 11.2, "pb_mrq": 0.8},
                ]}})
            if url.endswith("/api/fund/market/snapshot"):
                return _Response({"code": 0, "data": {"timestamp": 1784210584000, "item": [
                    {"thscode": "512170.SH", "ticker": "512170", "last_price": 0.34, "volume": 4000, "turnover": 1360},
                    {"thscode": "513330.SH", "ticker": "513330", "last_price": 0.45, "volume": 5000, "turnover": 2250},
                ]}})
            raise AssertionError(f"unexpected url: {url}")

        with patch("data_provider.hithink_fetcher.requests.get", side_effect=_fake_get):
            prefetched = manager.prefetch_realtime_quotes(["000883", "002415", "300226", "512170", "513330"])
            quote = manager.get_realtime_quote("000883")

        self.assertEqual(prefetched, 5)
        self.assertIsNotNone(quote)
        self.assertEqual(quote.source, RealtimeSource.HITHINK)
        self.assertEqual(quote.name, "湖北能源")
        self.assertEqual(quote.price, 4.58)

    def test_get_main_indices_returns_all_six_cn_indices(self):
        fetcher = HiThinkFetcher("unit-test-key", retry_backoff=0)
        calls = []
        payload = {
            "code": 0,
            "data": {
                "timestamp": 1784275991000,
                "total": 6,
                "item": [
                    {
                        "thscode": sym,
                        "ticker": sym.split(".")[0],
                        "last_price": 3000.0 + idx,
                        "price_change": 10.0,
                        "price_change_ratio_pct": 0.33,
                        "open_price": 2990.0,
                        "high_price": 3020.0,
                        "low_price": 2980.0,
                        "prev_price": 2990.0 + idx,
                        "volume": 1000000,
                        "turnover": 5000000000,
                    }
                    for idx, sym in enumerate(
                        ("000001.SH", "399001.SZ", "399006.SZ", "000688.SH", "000016.SH", "000300.SH")
                    )
                ],
            },
        }
        with patch("data_provider.hithink_fetcher.requests.get", side_effect=self._capture(calls, [_Response(payload)])):
            self.assertIsNone(fetcher.get_main_indices(region="us"))
            rows = fetcher.get_main_indices(region="cn")

        self.assertEqual(len(calls), 1)
        self.assertTrue(calls[0][0].endswith("/api/a-share-index/prices/snapshot"))
        self.assertEqual(len(rows), 6)
        self.assertEqual(rows[0]["code"], "000001")
        self.assertEqual(rows[0]["name"], "上证指数")
        self.assertEqual(rows[0]["current"], 3000.0)
        self.assertEqual(rows[0]["change_pct"], 0.33)
        self.assertGreater(rows[0]["amplitude"], 0)

    def test_get_belong_board_normalizes_and_skips_etf(self):
        fetcher = HiThinkFetcher("unit-test-key", retry_backoff=0)
        calls = []
        payload = {
            "code": 0,
            "data": {
                "item": [{
                    "thscode": "000883.SZ",
                    "index_list": [
                        {"thscode": "881145.TI", "name": "电力", "type": "industry"},
                        {"thscode": "885338.TI", "name": "水利", "type": "cn_concept"},
                    ],
                }],
            },
        }
        with patch("data_provider.hithink_fetcher.requests.get", side_effect=self._capture(calls, [_Response(payload)])):
            self.assertIsNone(fetcher.get_belong_board("512170"))
            boards = fetcher.get_belong_board("000883")

        self.assertEqual(len(calls), 1)
        self.assertTrue(calls[0][0].endswith("/api/a-share-index/constituents/ths-index-list-by-stock"))
        self.assertEqual(calls[0][1], {"thscode": "000883.SZ"})
        self.assertEqual(len(boards), 2)
        self.assertEqual(boards[0], {"name": "电力", "code": "881145.TI", "type": "industry"})

    def test_get_belong_board_prioritizes_industry_before_concepts(self):
        fetcher = HiThinkFetcher("unit-test-key", retry_backoff=0)
        payload = {
            "code": 0,
            "data": {
                "item": [{
                    "thscode": "000883.SZ",
                    "index_list": [
                        {"thscode": "885338.TI", "name": "融资融券", "type": "cn_concept"},
                        {"thscode": "881145.TI", "name": "电力", "type": "industry"},
                        {"thscode": "885430.TI", "name": "天然气", "type": "cn_concept"},
                    ],
                }],
            },
        }
        with patch("data_provider.hithink_fetcher.requests.get", return_value=_Response(payload)):
            boards = fetcher.get_belong_board("000883")

        self.assertEqual([b["name"] for b in boards], ["电力", "融资融券", "天然气"])

    def test_get_main_indices_rejects_missing_or_zero_last_price(self):
        fetcher = HiThinkFetcher("unit-test-key", retry_backoff=0)
        payload = {
            "code": 0,
            "data": {
                "item": [
                    {
                        "thscode": sym,
                        "last_price": None if sym == "000001.SH" else 3000.0,
                        "prev_price": 2990.0,
                    }
                    for sym in ("000001.SH", "399001.SZ", "399006.SZ", "000688.SH", "000016.SH", "000300.SH")
                ],
            },
        }
        with patch("data_provider.hithink_fetcher.requests.get", return_value=_Response(payload)):
            self.assertIsNone(fetcher.get_main_indices(region="cn"))

    def test_hot_stocks_and_limit_up_pool(self):
        fetcher = HiThinkFetcher("unit-test-key", retry_backoff=0)
        calls = []

        def _fake_get(url, params=None, headers=None, timeout=None):
            calls.append((url, params))
            if url.endswith("/api/a-share/special-data/hot-stock-list"):
                return _Response({"code": 0, "data": {"item": [
                    {"thscode": "603822.SH", "ticker": "603822", "name": "嘉澳环保", "rank": 1, "heat": "1941909", "rank_change": 7, "rank_trend": "up"},
                ]}})
            if url.endswith("/api/a-share/special-data/limit-up-pool"):
                return _Response({"code": 0, "data": {"item": [
                    {
                        "thscode": "603986.SH",
                        "ticker": "603986",
                        "name": "兆易创新",
                        "last_price": 118.23,
                        "price_change_ratio_pct": 10.0,
                        "limit_up_time": "09:34",
                        "open_times": 1,
                        "limit_up_reason": "存储芯片",
                        "continue_day_text": "2连板",
                        "continue_day_cnt": 2,
                        "seal_money": 123456789.0,
                    },
                ]}})
            raise AssertionError(f"unexpected url: {url}")

        with patch("data_provider.hithink_fetcher.requests.get", side_effect=_fake_get):
            hot = fetcher.get_hot_stocks(n=5)
            pool = fetcher.get_limit_up_pool(date="20261222", n=10)

        self.assertEqual(hot[0]["code"], "603822")
        self.assertEqual(hot[0]["source"], "同花顺热榜")
        self.assertEqual(pool[0]["code"], "603986")
        self.assertEqual(pool[0]["first_limit_time"], "093400")
        self.assertEqual(pool[0]["consecutive_boards"], 2)
        self.assertEqual(pool[0]["break_count"], 1)
        self.assertEqual(pool[0]["limit_up_reason"], "存储芯片")
        self.assertIn("date_ms", calls[1][1])

    def test_limit_up_pool_rejects_invalid_date_without_http(self):
        fetcher = HiThinkFetcher("unit-test-key", retry_backoff=0)
        with patch("data_provider.hithink_fetcher.requests.get") as get:
            self.assertIsNone(fetcher.get_limit_up_pool(date="bad-date"))
            self.assertIsNone(fetcher.get_limit_up_pool(date="2026-13-40"))
        get.assert_not_called()

    def test_special_data_permission_denials_are_isolated(self):
        fetcher = HiThinkFetcher("unit-test-key", retry_backoff=0)
        with patch(
            "data_provider.hithink_fetcher.requests.get",
            return_value=_Response({"code": 2003, "message": "denied"}),
        ):
            self.assertIsNone(fetcher.get_dragon_tiger_list())

        self.assertFalse(fetcher.is_available("dragon_tiger"))
        self.assertTrue(fetcher.is_available("hot_stocks"))
        self.assertTrue(fetcher.is_available("limit_up_pool"))

    def test_dragon_tiger_and_financial_indicators(self):
        fetcher = HiThinkFetcher("unit-test-key", retry_backoff=0)
        calls = []

        def _fake_get(url, params=None, headers=None, timeout=None):
            calls.append((url, params))
            if url.endswith("/api/a-share/special-data/dragon-tiger-list"):
                return _Response({"code": 0, "data": {"trade_date": "2026-12-21", "board_type": "all", "stock_items": []}})
            if url.endswith("/api/a-share/financials/indicators"):
                return _Response({"code": 0, "data": {"thscode": "000883.SZ", "report": "2026-3", "abilities": []}})
            raise AssertionError(f"unexpected url: {url}")

        with patch("data_provider.hithink_fetcher.requests.get", side_effect=_fake_get):
            self.assertIsNone(fetcher.get_dragon_tiger_list(board_type="invalid"))
            self.assertIsNone(fetcher.get_financial_indicators("000883", "bad"))
            self.assertIsNone(fetcher.get_financial_indicators("512170", "2026-3"))
            lhb = fetcher.get_dragon_tiger_list(date="20261221", board_type="all")
            fin = fetcher.get_financial_indicators("000883", "2026-3")

        self.assertEqual(lhb["trade_date"], "2026-12-21")
        self.assertEqual(fin["report"], "2026-3")
        self.assertEqual(len(calls), 2)

    def test_stock_notices_news_and_flash(self):
        fetcher = HiThinkFetcher("unit-test-key", retry_backoff=0)
        calls = []

        def _fake_get(url, params=None, headers=None, timeout=None):
            calls.append((url, params))
            if url.endswith("/api/news/notice/list"):
                return _Response({"code": 0, "data": {"items": [
                    {"seq": "101", "title": "湖北能源：2026年公告", "date": "2026-12-22", "pc_url": "http://news.10jqka.com.cn/a.shtml"},
                ]}})
            if url.endswith("/api/news/stock/timeline-list"):
                return _Response({"code": 0, "data": {"items": [
                    {"id": "1", "title": "湖北能源获增持", "summary": "增持摘要", "source": "证券时报", "publish_time_ms": HiThinkFetcher._date_to_ms("2026-12-22"), "jump_url": "https://news.10jqka.com.cn/b.shtml"},
                ]}})
            if url.endswith("/api/fund/news/article-list"):
                return _Response({"code": 0, "data": {"item": [
                    {"id": "f1", "title": "医疗ETF净流入", "summary": "ETF摘要", "source": "基金报", "publish_time_ms": HiThinkFetcher._date_to_ms("2026-12-22"), "url": "https://example.com/f1"},
                ]}})
            if url.endswith("/api/news/flash/list"):
                return _Response({"code": 0, "data": {"items": [
                    {"id": "n1", "seq": "99", "title": "快讯标题", "summary": "快讯摘要", "encoded_url": "https://news.10jqka.com.cn/c.shtml", "create_time_ms": HiThinkFetcher._date_to_ms("2026-12-22")},
                ]}})
            raise AssertionError(f"unexpected url: {url}")

        with patch("data_provider.hithink_fetcher.requests.get", side_effect=_fake_get):
            self.assertIsNone(fetcher.get_stock_notices("512170"))
            self.assertIsNone(fetcher.get_news_flash(tag_id=99999))
            notices = fetcher.get_stock_notices("000883", limit=5)
            stock_news = fetcher.get_stock_news("000883", size=5)
            etf_news = fetcher.get_stock_news("512170", size=5)
            flashes = fetcher.get_news_flash(tag_id=21103, limit=5)

        self.assertEqual(notices[0]["source"], "同花顺公告")
        self.assertEqual(notices[0]["published_date"], "2026-12-22")
        self.assertEqual(stock_news[0]["title"], "湖北能源获增持")
        self.assertEqual(stock_news[0]["published_date"], "2026-12-22")
        self.assertEqual(etf_news[0]["title"], "医疗ETF净流入")
        self.assertEqual(etf_news[0]["url"], "https://example.com/f1")
        self.assertEqual(flashes[0]["seq"], "99")
        self.assertEqual(len(calls), 4)

    def test_search_notice_permission_denial_is_isolated(self):
        fetcher = HiThinkFetcher("unit-test-key", retry_backoff=0)
        with patch(
            "data_provider.hithink_fetcher.requests.get",
            return_value=_Response({"code": 2003, "message": "denied"}),
        ):
            self.assertIsNone(fetcher.get_stock_notices("000883"))

        self.assertFalse(fetcher.is_available("stock_notices"))
        self.assertTrue(fetcher.is_available("stock_news"))
        self.assertTrue(fetcher.is_available("fund_news"))
        self.assertTrue(fetcher.is_available("news_flash"))

    def test_dragon_tiger_cache_and_stock_flag(self):
        fetcher = HiThinkFetcher("unit-test-key", retry_backoff=0)
        calls = []
        payload = {
            "code": 0,
            "data": {
                "trade_date": "2026-12-21",
                "board_type": "all",
                "stock_items": [
                    {
                        "thscode": "002467.SZ",
                        "ticker": "002467",
                        "net_value": -1000000.0,
                        "buy_value": 5000000.0,
                        "sell_value": 6000000.0,
                        "org_net_value": 200000.0,
                        "hot_money_net_value": -1200000.0,
                        "range_days": 1,
                        "hot_rank": 3,
                    },
                    {
                        "thscode": "002467.SZ",
                        "ticker": "002467",
                        "net_value": -8164270.36,
                        "buy_value": 768702590.46,
                        "sell_value": 776866860.82,
                        "org_net_value": 416220.94,
                        "hot_money_net_value": 62108849.0,
                        "range_days": 3,
                        "hot_rank": 1,
                    },
                ],
            },
        }

        def _fake_get(url, params=None, headers=None, timeout=None):
            calls.append((url, params))
            return _Response(payload)

        with patch("data_provider.hithink_fetcher.requests.get", side_effect=_fake_get):
            hit = fetcher.get_stock_dragon_tiger_flag("002467")
            miss = fetcher.get_stock_dragon_tiger_flag("000883")

        self.assertEqual(len(calls), 1)
        self.assertTrue(hit["is_on_list"])
        self.assertEqual(hit["recent_count"], 2)
        self.assertEqual(hit["latest_date"], "2026-12-21")
        self.assertEqual(hit["net_value"], -8164270.36)
        self.assertEqual(hit["org_net_value"], 416220.94)
        self.assertEqual(hit["range_days"], 3)
        self.assertFalse(miss["is_on_list"])
        self.assertEqual(miss["trade_date"], "2026-12-21")

    def test_financial_summary_normalization_and_period_fallback(self):
        from datetime import date

        fetcher = HiThinkFetcher("unit-test-key", retry_backoff=0)
        calls = []

        def _fake_get(url, params=None, headers=None, timeout=None):
            calls.append(params["report"])
            if params["report"] == "2026-3":
                return _Response({"code": 0, "data": {"thscode": "000883.SZ", "report": "2026-3", "abilities": []}})
            return _Response({
                "code": 0,
                "data": {
                    "thscode": "000883.SZ",
                    "report": "2026-2",
                    "abilities": [
                        {"ability": "growth", "indicators": [
                            {"index_id": "calculate_operating_income_yoy_growth_ratio", "value": "-2.68095700"},
                            {"index_id": "calculate_parent_holder_net_profit_yoy_growth_ratio", "value": "-37.65587200"},
                        ]},
                        {"ability": "profitability", "indicators": [
                            {"index_id": "index_weighted_avg_roe", "value": "3.8900"},
                            {"index_id": "index_deduct_weighted_avg_roe", "value": "2.6800"},
                            {"index_id": "sale_gross_margin", "value": "25.8735"},
                            {"index_id": "sale_net_interest_ratio", "value": "12.1059"},
                        ]},
                        {"ability": "solvency", "indicators": [
                            {"index_id": "assets_debt_ratio", "value": "54.4632"},
                            {"index_id": "current_ratio", "value": "0.5270"},
                        ]},
                        {"ability": "cash-flow", "indicators": [
                            {"index_id": "net_profit_cash_content", "value": "405.52432300"},
                        ]},
                    ],
                },
            })

        with patch("data_provider.hithink_fetcher.requests.get", side_effect=_fake_get):
            summary = fetcher.get_financial_summary("000883", reference_date=date(2026, 12, 22))

        self.assertEqual(calls, ["2026-3", "2026-2"])
        self.assertEqual(summary["report_period"], "2026-2")
        self.assertEqual(summary["report_date"], "2026-06-30")
        self.assertEqual(summary["revenue_yoy"], -2.681)
        self.assertEqual(summary["net_profit_yoy"], -37.6559)
        self.assertEqual(summary["roe"], 3.89)
        self.assertEqual(summary["deduct_roe"], 2.68)
        self.assertEqual(summary["gross_margin"], 25.8735)
        self.assertEqual(summary["net_margin"], 12.1059)
        self.assertEqual(summary["debt_ratio"], 54.4632)
        self.assertEqual(summary["current_ratio"], 0.527)
        self.assertEqual(summary["net_profit_cash_content"], 405.5243)

    def test_manager_dragon_tiger_and_fundamental_supplement(self):
        manager = DataFetcherManager.__new__(DataFetcherManager)
        manager._fetchers_lock = RLock()
        manager._fetchers = []
        manager._fetchers_by_name = {}
        manager._fundamental_cache = {}
        manager._fundamental_cache_lock = RLock()
        manager._fundamental_adapter = MagicMock()
        manager._run_with_timeout = lambda fn, timeout, label, quarantine_key=None: (fn(), None, 5)
        manager._run_with_retry = lambda fn, timeout, label, quarantine_key=None: (fn(), None, 5)

        fake_ht = HiThinkFetcher("unit-test-key", retry_backoff=0)
        fake_ht.get_stock_dragon_tiger_flag = MagicMock(return_value={
            "trade_date": "2026-12-21",
            "is_on_list": True,
            "recent_count": 1,
            "latest_date": "2026-12-21",
            "net_value": -8164270.36,
            "buy_value": 10000000.0,
            "sell_value": 18164270.36,
            "org_net_value": 416220.94,
            "hot_money_net_value": -8580491.3,
            "range_days": 3,
            "hot_rank": 1,
        })
        fake_ht.get_financial_summary = MagicMock(return_value={
            "report_period": "2026-3",
            "report_date": "2026-09-30",
            "revenue_yoy": -2.68,
            "net_profit_yoy": -37.66,
            "roe": 3.89,
            "deduct_roe": 2.68,
            "gross_margin": 25.87,
            "net_margin": 12.11,
            "debt_ratio": 54.46,
            "current_ratio": 0.53,
            "net_profit_cash_content": 405.52,
        })
        manager._fetchers = [fake_ht]
        manager._fetchers_by_name = {"HiThinkFetcher": fake_ht}

        dt_hit = manager.get_dragon_tiger_context("002467", budget_seconds=5.0)
        self.assertEqual(dt_hit["status"], "ok")
        self.assertTrue(dt_hit["data"]["is_on_list"])
        self.assertEqual(dt_hit["data"]["org_net_value"], 416220.94)
        manager._fundamental_adapter.get_dragon_tiger_flag.assert_not_called()

        fake_ht.get_stock_dragon_tiger_flag.return_value = {
            "trade_date": "2026-12-21",
            "is_on_list": False,
            "recent_count": 0,
        }
        manager._fundamental_adapter.get_dragon_tiger_flag.return_value = {"status": "failed", "errors": ["em down"]}
        dt_miss = manager.get_dragon_tiger_context("000883", budget_seconds=5.0)
        self.assertEqual(dt_miss["status"], "partial")
        self.assertEqual(dt_miss["data"]["checked_trade_date"], "2026-12-21")
        self.assertEqual(dt_miss["data"]["note"], "latest_trade_date_only")

        manager._fundamental_adapter.get_fundamental_bundle.return_value = {
            "status": "failed",
            "growth": {},
            "earnings": {},
            "institution": {},
            "source_chain": [],
            "errors": ["akshare failed"],
        }
        manager.get_capital_flow_context = MagicMock(return_value={
            "status": "not_supported", "data": {}, "source_chain": [], "errors": []
        })
        manager.get_board_context = MagicMock(return_value={
            "status": "not_supported", "data": {}, "source_chain": [], "errors": []
        })
        ctx = manager.get_fundamental_context("000883", budget_seconds=10.0, realtime_quote=None)
        self.assertEqual(ctx["growth"]["status"], "ok")
        self.assertEqual(ctx["growth"]["data"]["gross_margin"], 25.87)
        self.assertEqual(ctx["earnings"]["data"]["financial_report"]["report_date"], "2026-09-30")
        self.assertEqual(ctx["earnings"]["data"]["financial_report"]["roe"], 3.89)
        self.assertNotIn("revenue", ctx["earnings"]["data"]["financial_report"])

        # Do not mix Q2 AkShare ratios with Q3 HiThink ratios: prefer strictly newer Q3 cleanly.
        manager._fundamental_cache = {}
        manager._fundamental_adapter.get_fundamental_bundle.return_value = {
            "status": "ok",
            "growth": {"revenue_yoy": 10.0, "gross_margin": 20.0},
            "earnings": {"financial_report": {"report_date": "2026-06-30", "revenue": 1234.0}},
            "institution": {},
            "source_chain": [],
            "errors": [],
        }
        ctx_newer = manager.get_fundamental_context("000883", budget_seconds=10.0, realtime_quote=None)
        self.assertEqual(ctx_newer["growth"]["data"]["report_date"], "2026-09-30")
        self.assertEqual(ctx_newer["growth"]["data"]["revenue_yoy"], -2.68)
        self.assertEqual(ctx_newer["earnings"]["data"]["financial_report"]["report_date"], "2026-06-30")
        self.assertEqual(ctx_newer["earnings"]["data"]["financial_report"]["revenue"], 1234.0)

        # Older HiThink report must not overwrite or mix into newer AkShare report.
        manager._fundamental_cache = {}
        manager._fundamental_adapter.get_fundamental_bundle.return_value = {
            "status": "ok",
            "growth": {"revenue_yoy": 5.0},
            "earnings": {"financial_report": {"report_date": "2026-12-31", "revenue": 2000.0}},
            "institution": {},
            "source_chain": [],
            "errors": [],
        }
        ctx_older = manager.get_fundamental_context("000883", budget_seconds=10.0, realtime_quote=None)
        self.assertEqual(ctx_older["growth"]["data"]["revenue_yoy"], 5.0)
        self.assertNotIn("debt_ratio", ctx_older["growth"]["data"])

    def test_market_flashes_and_prompt_blocks(self):
        fake_np = types.ModuleType("newspaper")
        fake_np.Article = MagicMock
        fake_np.Config = MagicMock
        with patch.dict(sys.modules, {"newspaper": fake_np} if "newspaper" not in sys.modules else {}):
            from src.search_service import SearchResponse, SearchResult, SearchService
            from src.market_analyzer import MarketAnalyzer
            from src.analyzer import GeminiAnalyzer

        service = SearchService(hithink_api_key="unit-test-key")
        with patch.object(
            service._hithink_fetcher,
            "get_news_flash",
            return_value=[
                {"title": "央行流动性投放", "summary": "逆回购摘要", "url": "https://flash/1", "published_date": "2026-12-22", "source": "同花顺快讯"},
                {"title": "央行流动性投放(重复)", "summary": "dup", "url": "https://flash/1", "published_date": "2026-12-22", "source": "同花顺快讯"},
                {"title": "重复新闻", "summary": "dup", "url": "https://web/1", "published_date": "2026-12-22", "source": "同花顺快讯"},
            ],
        ):
            flashes = service.get_market_flashes(limit=4)
        self.assertEqual(len(flashes), 3)
        self.assertEqual(flashes[0].source, "同花顺快讯")

        web_resp = SearchResponse(
            query="A股大盘",
            results=[SearchResult(title="收盘综述", snippet="summary", url="https://web/1", source="Tavily", published_date="2026-12-22")],
            provider="Tavily",
            success=True,
        )
        fake_search = MagicMock()
        fake_search.search_stock_news.return_value = web_resp
        fake_search.get_market_flashes.return_value = flashes

        cn_ma = MarketAnalyzer(search_service=fake_search, region="cn")
        merged_cn = cn_ma.search_market_news()
        self.assertEqual(merged_cn[0].title, "央行流动性投放")
        self.assertEqual(merged_cn[1].title, "收盘综述")
        self.assertEqual(sum(1 for item in merged_cn if item.url == "https://flash/1"), 1)
        self.assertTrue(all(item.title != "重复新闻" for item in merged_cn))

        fake_search.get_market_flashes.reset_mock()
        us_ma = MarketAnalyzer(search_service=fake_search, region="us")
        us_ma.search_market_news()
        fake_search.get_market_flashes.assert_not_called()

        analyzer = GeminiAnalyzer.__new__(GeminiAnalyzer)
        prompt = analyzer._format_prompt({
            "code": "002467",
            "name": "二六三",
            "date": "2026-12-22",
            "today": {"close": 6.5, "open": 6.2, "high": 6.6, "low": 6.1, "pct_chg": 4.8},
            "fundamental_context": {
                "growth": {
                    "status": "ok",
                    "data": {
                        "report_date": "2026-09-30",
                        "revenue_yoy": -2.68,
                        "net_profit_yoy": -37.66,
                        "gross_margin": 25.87,
                        "net_margin": float("nan"),
                        "debt_ratio": True,
                        "net_profit_cash_content": 405.52,
                    },
                },
                "dragon_tiger": {
                    "status": "ok",
                    "data": {
                        "is_on_list": True,
                        "latest_date": "2026-12-21",
                        "range_days": 3,
                        "net_value": -8164270.36,
                        "org_net_value": float("inf"),
                        "hot_money_net_value": 62108849.0,
                        "buy_value": 768702590.46,
                        "sell_value": 776866860.82,
                    },
                },
            },
        }, "二六三")
        self.assertIn("成长与财务质量指标", prompt)
        self.assertIn("25.87%", prompt)
        self.assertIn("405.52%", prompt)
        self.assertNotIn("nan%", prompt)
        self.assertNotIn("1.00%", prompt)
        self.assertIn("龙虎榜动态", prompt)
        self.assertIn("-816.43 万元", prompt)
        self.assertNotIn("inf", prompt)
        self.assertIn("6210.88 万元", prompt)

    @staticmethod
    def _capture(calls, responses):
        def _get(url, params=None, headers=None, timeout=None):
            calls.append((url, params, headers, timeout))
            response = responses[min(len(calls) - 1, len(responses) - 1)]
            if isinstance(response, Exception):
                raise response
            return response

        return _get


if __name__ == "__main__":
    unittest.main()
