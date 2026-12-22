# -*- coding: utf-8 -*-
"""Optional HiThink Finance (fuyao) data provider for A-share stocks and ETFs.

Supported documented REST endpoints (base ``https://fuyao.aicubes.cn``,
header ``X-api-key``):
- ``GET /api/a-share/prices/historical`` (unadjusted A-share daily K-lines)
- ``GET /api/a-share/prices/snapshot`` (A-share realtime quote snapshot, batch)
- ``GET /api/a-share/valuations/snapshot`` (A-share PE/PB/name enrichment, batch)
- ``GET /api/fund/market/historical`` (forward-adjusted ETF daily K-lines)
- ``GET /api/fund/market/snapshot`` (ETF realtime quote snapshot, batch)
- ``GET /api/meta/tickers/search`` (stock/ETF display name lookup)
- ``GET /api/a-share-index/prices/snapshot`` (main A-share index snapshot)
- ``GET /api/a-share-index/constituents/ths-index-list-by-stock`` (stock belong boards)
- ``GET /api/a-share/special-data/hot-stock-list`` (THS hot stocks list)
- ``GET /api/a-share/special-data/limit-up-pool`` (limit-up pool & streak ladder)
- ``GET /api/a-share/special-data/dragon-tiger-list`` (dragon-tiger list)
- ``GET /api/a-share/financials/indicators`` (five-dimension financial indicators)
- ``GET /api/news/notice/list`` (A-share company announcements)
- ``GET /api/news/stock/timeline-list`` (A-share stock timeline news)
- ``GET /api/fund/news/article-list`` (ETF/fund news articles)
- ``GET /api/news/flash/list`` (market news flashes)

API keys and raw provider error bodies are never written into logs or exception
messages. Unsupported markets (HK, US, JP, KR, TW, AU) and indices are rejected
before any HTTP request is issued.
"""

from __future__ import annotations

from copy import deepcopy
import logging
import math
import re
import time
from datetime import datetime, timedelta, timezone
from threading import RLock
from typing import Any, Dict, List, Optional, Sequence, Tuple
from zoneinfo import ZoneInfo

import pandas as pd
import requests

from src.services.stock_list_parser import ParseStatus, parse_analysis_target

from .base import STANDARD_COLUMNS, BaseFetcher, DataFetchError, UnsupportedTargetError, _is_etf_code
from .realtime_types import RealtimeSource, UnifiedRealtimeQuote, safe_float, safe_int

logger = logging.getLogger(__name__)

_BASE_URL = "https://fuyao.aicubes.cn"
_HISTORICAL_PATH = "/api/a-share/prices/historical"
_SNAPSHOT_PATH = "/api/a-share/prices/snapshot"
_VALUATION_PATH = "/api/a-share/valuations/snapshot"
_ETF_HISTORICAL_PATH = "/api/fund/market/historical"
_ETF_SNAPSHOT_PATH = "/api/fund/market/snapshot"
_TICKER_SEARCH_PATH = "/api/meta/tickers/search"
_INDEX_SNAPSHOT_PATH = "/api/a-share-index/prices/snapshot"
_BELONG_BOARD_PATH = "/api/a-share-index/constituents/ths-index-list-by-stock"
_HOT_STOCK_LIST_PATH = "/api/a-share/special-data/hot-stock-list"
_LIMIT_UP_POOL_PATH = "/api/a-share/special-data/limit-up-pool"
_DRAGON_TIGER_LIST_PATH = "/api/a-share/special-data/dragon-tiger-list"
_FINANCIAL_INDICATORS_PATH = "/api/a-share/financials/indicators"
_NOTICE_LIST_PATH = "/api/news/notice/list"
_STOCK_NEWS_TIMELINE_PATH = "/api/news/stock/timeline-list"
_FUND_NEWS_LIST_PATH = "/api/fund/news/article-list"
_NEWS_FLASH_LIST_PATH = "/api/news/flash/list"
_VALID_FLASH_TAG_IDS = {21103, 34843, 33775, 21111, 21105, 21107}
_CN_MAIN_INDICES = (
    ("000001.SH", "000001", "上证指数"),
    ("399001.SZ", "399001", "深证成指"),
    ("399006.SZ", "399006", "创业板指"),
    ("000688.SH", "000688", "科创50"),
    ("000016.SH", "000016", "上证50"),
    ("000300.SH", "000300", "沪深300"),
)
_REPORT_PERIOD_RE = re.compile(r"^\d{4}-[1-4]$")
_VALID_DRAGON_TIGER_BOARDS = {"all", "org", "hot_money"}
_SHANGHAI = ZoneInfo("Asia/Shanghai")
# Stay under the documented 10-year A-share window and 5-year ETF window,
# including the end-of-day timestamp.
_MAX_WINDOW_DAYS = 3600
_MAX_ETF_WINDOW_DAYS = 1800
_MAX_BATCH_SIZE = 100
_QUOTE_CACHE_TTL_SECONDS = 30.0
_DRAGON_TIGER_CACHE_TTL_SECONDS = 300.0
_FINANCIAL_METRIC_MAP = {
    "calculate_operating_income_yoy_growth_ratio": "revenue_yoy",
    "calculate_parent_holder_net_profit_yoy_growth_ratio": "net_profit_yoy",
    "index_weighted_avg_roe": "roe",
    "index_deduct_weighted_avg_roe": "deduct_roe",
    "sale_gross_margin": "gross_margin",
    "sale_net_interest_ratio": "net_margin",
    "assets_debt_ratio": "debt_ratio",
    "current_ratio": "current_ratio",
    "net_profit_cash_content": "net_profit_cash_content",
}
_QUARTER_END_DATES = {1: "03-31", 2: "06-30", 3: "09-30", 4: "12-31"}
_AUTH_CODES = {2001}
_CAPABILITY_DENIED_CODE = 2003
_PERMISSION_CODE = 2004
_RATE_LIMIT_CODE = 4001
_SERVER_CODES = {5001, 5002, 5003}
_COOLDOWN_SECONDS = 60.0
_DAILY_LIMIT_COOLDOWN_SECONDS = 3600.0
_ADJUSTMENT = "none"
_ETF_ADJUSTMENT = "forward"


class HiThinkRequestError(DataFetchError):
    """Business or transport failure that must not include the API key."""

    def __init__(
        self,
        message: str,
        *,
        code: Optional[int] = None,
        permission: bool = False,
        rate_limited: bool = False,
        daily_limited: bool = False,
    ) -> None:
        super().__init__(message)
        self.code = code
        self.permission = permission
        self.rate_limited = rate_limited
        self.daily_limited = daily_limited


class HiThinkFetcher(BaseFetcher):
    """Optional HiThink provider for A-share/ETF daily bars, quotes, and names."""

    name = "HiThinkFetcher"
    priority = 100

    def __init__(
        self,
        api_key: Optional[str] = None,
        priority: int = 100,
        *,
        retry_backoff: float = 0.2,
    ) -> None:
        self.api_key = (api_key or "").strip()
        self.priority = max(0, int(priority))
        self.kline_adjust = _ADJUSTMENT
        self.timeout = 15.0
        self.retry_backoff = max(0.0, float(retry_backoff))
        self._lock = RLock()
        self._cooldown_until = 0.0
        self._capability_disabled_until: Dict[str, float] = {}
        self._daily_cache: Dict[Tuple[str, str], pd.DataFrame] = {}
        self._daily_coverage: Dict[Tuple[str, str], List[Tuple[str, str]]] = {}
        self._quote_cache: Dict[str, Tuple[float, UnifiedRealtimeQuote]] = {}
        self._dragon_tiger_cache: Dict[Tuple[str, str], Tuple[float, Dict[str, Any]]] = {}
        self._names: Dict[str, str] = {}
        self._last_error = ""
        self._successful = False

    def is_available(self, capability: str = "") -> bool:
        if not self.api_key:
            return False
        now = time.monotonic()
        with self._lock:
            if now < self._cooldown_until:
                return False
            if capability:
                disabled_until = self._capability_disabled_until.get(capability, 0.0)
                if now < disabled_until:
                    return False
        return True

    def _remember_error(
        self,
        message: str,
        *,
        cooldown: bool = False,
        cooldown_seconds: float = _COOLDOWN_SECONDS,
        capability: Optional[str] = None,
    ) -> None:
        with self._lock:
            self._last_error = message
            deadline = time.monotonic() + cooldown_seconds
            if cooldown:
                self._cooldown_until = max(self._cooldown_until, deadline)
            if capability:
                previous = self._capability_disabled_until.get(capability, 0.0)
                self._capability_disabled_until[capability] = max(previous, deadline)

    def _mark_success(self) -> None:
        with self._lock:
            self._successful = True
            self._last_error = ""

    def _target_info(self, stock_code: str) -> Tuple[str, str, bool]:
        """Resolve a project code to ``(thscode, pure_code, is_etf)``.

        Exchange comes from the existing analysis-target parser. Indices and
        non-mainland targets are rejected before any HTTP request is issued.
        """
        target = parse_analysis_target(stock_code)
        if target.asset_type != ParseStatus.STOCK:
            raise UnsupportedTargetError("HiThink API supports A-share stocks and ETFs only")
        if target.exchange not in {"SH", "SZ", "BJ"}:
            raise UnsupportedTargetError("HiThink API supports SH, SZ, and BJ targets only")
        code = target.normalized_code
        if not re.fullmatch(r"\d{6}", code):
            raise UnsupportedTargetError("HiThink API supports 6-digit A-share codes only")
        is_etf = _is_etf_code(code)
        if is_etf and target.exchange not in {"SH", "SZ"}:
            raise UnsupportedTargetError("HiThink ETF API supports SH and SZ ETFs only")
        return f"{code}.{target.exchange}", code, is_etf

    def _thscode(self, stock_code: str) -> Tuple[str, str]:
        """Resolve an ordinary A-share stock code to ``(thscode, pure_code)``."""
        thscode, code, is_etf = self._target_info(stock_code)
        if is_etf:
            raise UnsupportedTargetError("HiThink A-share stock endpoint does not accept ETFs")
        return thscode, code

    @staticmethod
    def _is_daily_limited_payload(payload: Any) -> bool:
        if not isinstance(payload, dict):
            return False
        message = payload.get("message")
        return isinstance(message, str) and "daily_limited" in message.lower()

    @staticmethod
    def _is_daily_limited_response(response: Any) -> bool:
        try:
            payload = response.json()
        except (ValueError, TypeError, AttributeError):
            return False
        return HiThinkFetcher._is_daily_limited_payload(payload)

    def _request(
        self,
        path: str,
        params: Dict[str, Any],
        *,
        capability: str = "daily_data",
    ) -> Dict[str, Any]:
        """Send one REST request. Permission failures cool only ``capability``."""
        if not self.api_key:
            raise DataFetchError("HiThink API key is not configured")
        if not self.is_available(capability):
            raise DataFetchError("HiThink is cooling down after an authentication, permission, or rate-limit failure")

        url = f"{_BASE_URL}{path}"
        headers = {"X-api-key": self.api_key, "Accept": "application/json"}
        last_error: Optional[Exception] = None
        for attempt in range(3):
            try:
                response = requests.get(url, params=params, headers=headers, timeout=self.timeout)
            except requests.Timeout:
                last_error = HiThinkRequestError("HiThink request timed out")
                logger.warning("[HiThinkFetcher] request timed out: path=%s attempt=%s", path, attempt + 1)
                self._sleep_before_retry(attempt)
                continue
            except requests.RequestException:
                last_error = HiThinkRequestError("HiThink request failed")
                logger.warning("[HiThinkFetcher] request failed: path=%s attempt=%s", path, attempt + 1)
                self._sleep_before_retry(attempt)
                continue

            if response.status_code != 200:
                if response.status_code == 429:
                    if self._is_daily_limited_response(response):
                        last_error = HiThinkRequestError(
                            "HiThink daily quota limit reached",
                            code=_RATE_LIMIT_CODE,
                            rate_limited=True,
                            daily_limited=True,
                        )
                        self._remember_error(
                            str(last_error),
                            cooldown=True,
                            cooldown_seconds=_DAILY_LIMIT_COOLDOWN_SECONDS,
                        )
                        raise last_error
                    last_error = HiThinkRequestError("HiThink rate limit", code=429, rate_limited=True)
                    if attempt < 2:
                        self._sleep_before_retry(attempt)
                        continue
                    self._remember_error(str(last_error), cooldown=True)
                    raise last_error
                last_error = HiThinkRequestError(f"HiThink HTTP {response.status_code}")
                if response.status_code >= 500:
                    self._sleep_before_retry(attempt)
                    continue
                if response.status_code in {401, 403}:
                    self._remember_error("HiThink authentication failed", cooldown=True)
                raise last_error

            try:
                payload = response.json()
            except ValueError as exc:
                logger.warning("[HiThinkFetcher] invalid JSON: path=%s", path)
                raise HiThinkRequestError("HiThink returned invalid JSON") from exc
            if not isinstance(payload, dict):
                logger.warning("[HiThinkFetcher] response is not an object: path=%s", path)
                raise HiThinkRequestError("HiThink response is not an object")

            code = payload.get("code")
            if code == 0:
                self._mark_success()
                return payload

            request_id = payload.get("request_id")
            logger.warning(
                "[HiThinkFetcher] business error: path=%s code=%s request_id=%s",
                path,
                code,
                request_id,
            )
            daily_limited = code == _RATE_LIMIT_CODE and self._is_daily_limited_payload(payload)
            error = self._error_from_code(code, daily_limited=daily_limited)
            if error.daily_limited:
                self._remember_error(
                    str(error),
                    cooldown=True,
                    cooldown_seconds=_DAILY_LIMIT_COOLDOWN_SECONDS,
                )
                raise error
            if error.code == _RATE_LIMIT_CODE:
                last_error = error
                if attempt < 2:
                    self._sleep_before_retry(attempt)
                    continue
                self._remember_error(str(error), cooldown=True)
                raise error
            if error.code in _SERVER_CODES and attempt < 2:
                last_error = error
                self._sleep_before_retry(attempt)
                continue
            if error.code in _AUTH_CODES:
                self._remember_error(str(error), cooldown=True)
            elif error.permission:
                self._remember_error(str(error), capability=capability)
            else:
                self._remember_error(str(error))
            raise error

        if last_error is not None:
            if isinstance(last_error, HiThinkRequestError) and (
                last_error.code == _RATE_LIMIT_CODE or last_error.rate_limited
            ):
                cooldown_seconds = (
                    _DAILY_LIMIT_COOLDOWN_SECONDS if last_error.daily_limited else _COOLDOWN_SECONDS
                )
                self._remember_error(str(last_error), cooldown=True, cooldown_seconds=cooldown_seconds)
            raise last_error
        raise HiThinkRequestError("HiThink request failed")

    def _sleep_before_retry(self, attempt: int) -> None:
        if attempt >= 2 or self.retry_backoff <= 0:
            return
        time.sleep(self.retry_backoff * (2 ** attempt))

    @staticmethod
    def _error_from_code(code: Any, *, daily_limited: bool = False) -> HiThinkRequestError:
        if code in _AUTH_CODES:
            return HiThinkRequestError("HiThink authentication failed", code=int(code))
        if code in {_CAPABILITY_DENIED_CODE, _PERMISSION_CODE}:
            return HiThinkRequestError(
                "HiThink credential is not authorized for this capability",
                code=int(code),
                permission=True,
            )
        if code == _RATE_LIMIT_CODE:
            if daily_limited:
                return HiThinkRequestError(
                    "HiThink daily quota limit reached",
                    code=int(code),
                    rate_limited=True,
                    daily_limited=True,
                )
            return HiThinkRequestError("HiThink rate limit", code=int(code), rate_limited=True)
        if code in _SERVER_CODES:
            return HiThinkRequestError("HiThink upstream error", code=int(code))
        if code in {1001, 1002, 1003, 1004}:
            return HiThinkRequestError(f"HiThink rejected the request parameters ({code})", code=int(code))
        if code in {3001, 3004}:
            return HiThinkRequestError("HiThink does not have this target", code=int(code))
        if code == 3002:
            return HiThinkRequestError("HiThink data is not ready", code=int(code))
        return HiThinkRequestError(
            "HiThink returned an unsuccessful response",
            code=code if isinstance(code, int) else None,
        )

    @staticmethod
    def _finite_float(value: Any) -> Optional[float]:
        number = safe_float(value)
        if number is None or not math.isfinite(number):
            return None
        return number

    @staticmethod
    def _date_to_ms(date_str: str, *, end_of_day: bool = False) -> int:
        moment = datetime.strptime(date_str, "%Y-%m-%d").replace(tzinfo=_SHANGHAI)
        if end_of_day:
            moment = moment + timedelta(days=1) - timedelta(milliseconds=1)
        return int(moment.timestamp() * 1000)

    @staticmethod
    def _ms_to_date(value: Any) -> Optional[str]:
        number = HiThinkFetcher._finite_float(value)
        if number is None:
            return None
        moment = datetime.fromtimestamp(number / 1000, tz=timezone.utc).astimezone(_SHANGHAI)
        return moment.strftime("%Y-%m-%d")

    @staticmethod
    def _ms_to_iso(value: Any) -> Optional[str]:
        number = HiThinkFetcher._finite_float(value)
        if number is None or number <= 0:
            return None
        try:
            moment = datetime.fromtimestamp(number / 1000, tz=timezone.utc).astimezone(_SHANGHAI)
            return moment.isoformat()
        except (OSError, OverflowError, ValueError):
            return None

    @staticmethod
    def _windows(start_date: str, end_date: str, *, max_days: int = _MAX_WINDOW_DAYS) -> List[Tuple[str, str]]:
        start = datetime.strptime(start_date, "%Y-%m-%d")
        end = datetime.strptime(end_date, "%Y-%m-%d")
        if end < start:
            return []
        windows: List[Tuple[str, str]] = []
        cursor = start
        while cursor <= end:
            chunk_end = min(end, cursor + timedelta(days=max_days))
            windows.append((cursor.strftime("%Y-%m-%d"), chunk_end.strftime("%Y-%m-%d")))
            cursor = chunk_end + timedelta(days=1)
        return windows

    def _cache_key(self, thscode: str, *, is_etf: bool = False) -> Tuple[str, str]:
        return thscode, (_ETF_ADJUSTMENT if is_etf else self.kline_adjust)

    @staticmethod
    def _next_day(date_str: str) -> str:
        return (datetime.strptime(date_str, "%Y-%m-%d") + timedelta(days=1)).strftime("%Y-%m-%d")

    @staticmethod
    def _previous_day(date_str: str) -> str:
        return (datetime.strptime(date_str, "%Y-%m-%d") - timedelta(days=1)).strftime("%Y-%m-%d")

    @classmethod
    def _merge_coverage(
        cls,
        ranges: List[Tuple[str, str]],
        start_date: str,
        end_date: str,
    ) -> List[Tuple[str, str]]:
        """Merge only overlapping or adjacent inclusive ranges."""
        if end_date < start_date:
            return list(ranges)
        pending = sorted([*ranges, (start_date, end_date)])
        merged: List[Tuple[str, str]] = []
        for start, end in pending:
            if end < start:
                continue
            if not merged or start > cls._next_day(merged[-1][1]):
                merged.append((start, end))
                continue
            merged[-1] = (merged[-1][0], max(merged[-1][1], end))
        return merged

    @classmethod
    def _subtract_coverage(
        cls,
        ranges: List[Tuple[str, str]],
        start_date: str,
        end_date: str,
    ) -> List[Tuple[str, str]]:
        """Drop a window that a later payload no longer covers."""
        if end_date < start_date:
            return list(ranges)
        kept: List[Tuple[str, str]] = []
        for start, end in ranges:
            if end < start_date or start > end_date:
                kept.append((start, end))
                continue
            if start < start_date:
                kept.append((start, cls._previous_day(start_date)))
            if end > end_date:
                kept.append((cls._next_day(end_date), end))
        return kept

    @staticmethod
    def _range_covered(ranges: List[Tuple[str, str]], start_date: str, end_date: str) -> bool:
        return any(covered_start <= start_date and covered_end >= end_date for covered_start, covered_end in ranges)

    @staticmethod
    def _has_daily_rows(frame: pd.DataFrame) -> bool:
        return (
            frame is not None
            and not frame.empty
            and "date" in frame.columns
            and bool(frame["date"].notna().any())
        )

    def _usable_daily_frame(self, frame: pd.DataFrame) -> pd.DataFrame:
        """Rows that survive the same cleaning as ``_normalize_data``."""
        if not self._has_daily_rows(frame):
            return frame.iloc[0:0].copy()
        parsed = pd.to_datetime(frame["date"], errors="coerce")
        numbers = {
            column: pd.to_numeric(frame.get(column), errors="coerce").replace(
                [math.inf, -math.inf], pd.NA
            )
            for column in ("open_price", "high_price", "low_price", "close_price", "volume")
        }
        mask = parsed.notna()
        for series in numbers.values():
            mask = mask & series.notna()
        mask = mask & (numbers["close_price"] > 0) & (numbers["volume"] >= 0)
        return frame.loc[mask].copy()

    def _usable_daily_dates(self, frame: pd.DataFrame) -> List[str]:
        """Dates that survive the same cleaning as ``_normalize_data``."""
        usable = self._usable_daily_frame(frame)
        if usable.empty:
            return []
        parsed = pd.to_datetime(usable["date"], errors="coerce").dt.strftime("%Y-%m-%d")
        return sorted(set(parsed.dropna().tolist()))

    @staticmethod
    def _only_weekend(first: datetime, last: datetime) -> bool:
        """True when every day from first through last is Saturday or Sunday."""
        if last < first:
            return True
        cursor = first
        while cursor <= last:
            if cursor.weekday() < 5:
                return False
            cursor += timedelta(days=1)
        return True

    @classmethod
    def _sessions_continue(cls, previous: str, current: str) -> bool:
        """Join the next session only when no weekday is missing."""
        prev = datetime.strptime(previous, "%Y-%m-%d")
        nxt = datetime.strptime(current, "%Y-%m-%d")
        gap = (nxt - prev).days
        if gap == 1:
            return True
        return gap == 3 and prev.weekday() == 4 and nxt.weekday() == 0

    @classmethod
    def _session_spans(cls, dates: List[str]) -> List[Tuple[str, str]]:
        """Join consecutive sessions and a Friday-to-Monday weekend only."""
        spans: List[Tuple[str, str]] = []
        for day in dates:
            if not spans:
                spans.append((day, day))
                continue
            start, end = spans[-1]
            if cls._sessions_continue(end, day):
                spans[-1] = (start, day)
                continue
            spans.append((day, day))
        return spans

    @classmethod
    def _covers_requested_window(cls, dates: List[str], start_date: str, end_date: str) -> bool:
        spans = cls._session_spans(dates)
        if len(spans) != 1 or end_date < start_date:
            return False
        span_start, span_end = spans[0]
        if span_start < start_date or span_end > end_date:
            return False
        start = datetime.strptime(start_date, "%Y-%m-%d")
        end = datetime.strptime(end_date, "%Y-%m-%d")
        first = datetime.strptime(span_start, "%Y-%m-%d")
        last = datetime.strptime(span_end, "%Y-%m-%d")
        return cls._only_weekend(start, first - timedelta(days=1)) and cls._only_weekend(
            last + timedelta(days=1),
            end,
        )

    @staticmethod
    def _cn_sessions(start_date: str, end_date: str) -> Optional[List[str]]:
        """CN session labels, or None when the trading calendar is unavailable."""
        from datetime import date as date_cls

        from src.core.trading_calendar import get_trading_dates

        sessions = get_trading_dates(
            "cn",
            date_cls.fromisoformat(start_date),
            date_cls.fromisoformat(end_date),
        )
        if sessions is None:
            return None
        return [pd.Timestamp(session).strftime("%Y-%m-%d") for session in sessions]

    def _omits_trading_day(self, dates: List[str], start_date: str, end_date: str) -> bool:
        """True when a CN session inside the request is absent from the response."""
        if not dates or end_date < start_date:
            return False
        sessions = self._cn_sessions(start_date, end_date)
        if sessions is None:
            return not self._covers_requested_window(dates, start_date, end_date)
        returned = set(dates)
        return any(session not in returned for session in sessions)

    def _store_daily(
        self,
        thscode: str,
        start_date: str,
        end_date: str,
        frame: pd.DataFrame,
        *,
        is_etf: bool = False,
    ) -> bool:
        incoming = self._usable_daily_frame(frame)
        dates = self._usable_daily_dates(incoming)
        if not dates or end_date < start_date:
            return False
        covers = self._covers_requested_window(dates, start_date, end_date)
        covered = [(start_date, end_date)] if covers else self._session_spans(dates)
        with self._lock:
            key = self._cache_key(thscode, is_etf=is_etf)
            current = self._daily_cache.get(key)
            if current is None or current.empty:
                stored = incoming
            else:
                stored = pd.concat([current, incoming], ignore_index=True)
                if "date" in stored.columns:
                    stored = stored.drop_duplicates(subset=["date"], keep="last").reset_index(drop=True)
            self._daily_cache[key] = stored
            ranges = self._daily_coverage.get(key, [])
            if not covers:
                ranges = self._subtract_coverage(ranges, start_date, end_date)
            for covered_start, covered_end in covered:
                ranges = self._merge_coverage(ranges, covered_start, covered_end)
            self._daily_coverage[key] = ranges
            return True

    def _load_daily(
        self,
        thscode: str,
        start_date: str,
        end_date: str,
        *,
        is_etf: bool = False,
    ) -> Optional[pd.DataFrame]:
        with self._lock:
            key = self._cache_key(thscode, is_etf=is_etf)
            if not self._range_covered(self._daily_coverage.get(key, []), start_date, end_date):
                return None
            cached = self._daily_cache.get(key)
            if cached is None or cached.empty:
                return None
            frame = cached.copy()
        if "date" not in frame.columns:
            return None
        dates = pd.to_datetime(frame["date"], errors="coerce")
        mask = dates.notna() & (dates >= pd.Timestamp(start_date)) & (dates <= pd.Timestamp(end_date))
        return frame.loc[mask].reset_index(drop=True)

    def _bars_frame(self, rows: Any, *, thscode: str) -> pd.DataFrame:
        if rows is None:
            return pd.DataFrame()
        if not isinstance(rows, list) or not all(isinstance(row, dict) for row in rows):
            raise HiThinkRequestError("HiThink historical response has an invalid item list")
        frame = pd.DataFrame(rows)
        if frame.empty:
            return frame
        required = {"date_ms", "open_price", "high_price", "low_price", "close_price", "volume", "turnover"}
        if not required.issubset(frame.columns):
            raise HiThinkRequestError("HiThink historical response is missing required fields")
        frame["date"] = frame["date_ms"].map(self._ms_to_date)
        frame["thscode"] = thscode
        return frame

    def _fetch_historical_window(
        self,
        thscode: str,
        start_date: str,
        end_date: str,
        *,
        is_etf: bool = False,
    ) -> pd.DataFrame:
        params: Dict[str, Any] = {
            "thscode": thscode,
            "interval": "1d",
            "start": self._date_to_ms(start_date),
            "end": self._date_to_ms(end_date, end_of_day=True),
        }
        if is_etf:
            path = _ETF_HISTORICAL_PATH
            capability = "etf_daily"
        else:
            path = _HISTORICAL_PATH
            params["adjust"] = self.kline_adjust
            capability = "daily_data"
        payload = self._request(path, params, capability=capability)
        data = payload.get("data") or {}
        if not isinstance(data, dict):
            raise HiThinkRequestError("HiThink historical response data is invalid")
        return self._bars_frame(data.get("item"), thscode=thscode)

    def _fetch_raw_data(self, stock_code: str, start_date: str, end_date: str) -> pd.DataFrame:
        thscode, _code, is_etf = self._target_info(stock_code)
        cached = self._load_daily(thscode, start_date, end_date, is_etf=is_etf)
        if cached is not None:
            return cached
        max_days = _MAX_ETF_WINDOW_DAYS if is_etf else _MAX_WINDOW_DAYS
        frames: List[pd.DataFrame] = []
        for window_start, window_end in self._windows(start_date, end_date, max_days=max_days):
            window = self._fetch_historical_window(thscode, window_start, window_end, is_etf=is_etf)
            frames.append(window)
            self._store_daily(thscode, window_start, window_end, window, is_etf=is_etf)
        frame = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
        dates = self._usable_daily_dates(frame)
        if self._omits_trading_day(dates, start_date, end_date):
            raise DataFetchError("HiThink daily bars omit a trading day in the requested window")
        return frame

    def _normalize_data(self, df: pd.DataFrame, stock_code: str) -> pd.DataFrame:
        _thscode, code, is_etf = self._target_info(stock_code)
        adjustment = _ETF_ADJUSTMENT if is_etf else self.kline_adjust
        if df.empty:
            empty = pd.DataFrame(columns=["code", *STANDARD_COLUMNS])
            empty.attrs["price_adjustment"] = adjustment
            return empty
        result = pd.DataFrame(
            {
                "date": df["date"],
                "open": pd.to_numeric(df["open_price"], errors="coerce"),
                "high": pd.to_numeric(df["high_price"], errors="coerce"),
                "low": pd.to_numeric(df["low_price"], errors="coerce"),
                "close": pd.to_numeric(df["close_price"], errors="coerce"),
                "volume": pd.to_numeric(df["volume"], errors="coerce"),
                "amount": pd.to_numeric(df["turnover"], errors="coerce"),
            }
        )
        for column in ("open", "high", "low", "close", "volume", "amount"):
            result[column] = result[column].replace([math.inf, -math.inf], pd.NA)
        result["date"] = pd.to_datetime(result["date"], errors="coerce").dt.strftime("%Y-%m-%d")
        candidate_dates = result["date"].dropna()
        result = result.dropna(subset=["date", "open", "high", "low", "close", "volume"])
        result = result[(result["close"] > 0) & (result["volume"] >= 0)]
        if not result.empty:
            first = result["date"].min()
            last = result["date"].max()
            kept = set(result["date"].tolist())
            if any(first < day < last and day not in kept for day in candidate_dates):
                raise DataFetchError("HiThink daily bars contain an interior gap")
        result = result.sort_values("date").drop_duplicates("date", keep="last")
        previous = result["close"].shift(1)
        result["pct_chg"] = ((result["close"] / previous.where(previous > 0)) - 1) * 100
        result["code"] = code
        result = result[["code", *STANDARD_COLUMNS]].reset_index(drop=True)
        result.attrs["price_adjustment"] = adjustment
        return result

    def _load_stock_valuations(self, thscodes: Sequence[str]) -> Dict[str, Dict[str, Any]]:
        """Best-effort batch valuation enrichment for A-share stocks."""
        if not thscodes or not self.is_available("valuation"):
            return {}
        try:
            payload = self._request(
                _VALUATION_PATH,
                {"thscodes": ",".join(thscodes)},
                capability="valuation",
            )
        except DataFetchError:
            return {}
        data = payload.get("data") or {}
        items = data.get("item") if isinstance(data, dict) else None
        if not isinstance(items, list):
            return {}
        valuations: Dict[str, Dict[str, Any]] = {}
        new_names: Dict[str, str] = {}
        for row in items:
            if not isinstance(row, dict):
                continue
            row_thscode = str(row.get("thscode") or "").strip().upper()
            if not row_thscode:
                continue
            valuations[row_thscode] = row
            ticker = str(row.get("ticker") or row_thscode.split(".", 1)[0]).strip()
            name = str(row.get("name") or "").strip()
            if ticker and name:
                new_names[ticker] = name
        if new_names:
            with self._lock:
                self._names.update(new_names)
        return valuations

    def _quote_from_stock_row(
        self,
        row: Dict[str, Any],
        *,
        provider_timestamp: Optional[str],
        valuation: Optional[Dict[str, Any]] = None,
    ) -> UnifiedRealtimeQuote:
        price = self._finite_float(row.get("last_price"))
        if price is None or price <= 0:
            raise DataFetchError("HiThink stock quote missing valid price")
        row_thscode = str(row.get("thscode") or "").strip().upper()
        code = str(row.get("ticker") or row_thscode.split(".", 1)[0]).strip()
        if not code:
            raise DataFetchError("HiThink stock quote missing ticker")
        with self._lock:
            cached_name = self._names.get(code, "")
        name = ""
        pe_ratio: Optional[float] = None
        pb_ratio: Optional[float] = None
        if isinstance(valuation, dict):
            name = str(valuation.get("name") or "").strip()
            pe_ratio = self._finite_float(valuation.get("pe_ttm"))
            pb_ratio = self._finite_float(valuation.get("pb_mrq"))
        volume_num = self._finite_float(row.get("volume"))
        volume = safe_int(volume_num) if volume_num is not None and volume_num >= 0 else None
        return UnifiedRealtimeQuote(
            code=code,
            name=name or cached_name,
            source=RealtimeSource.HITHINK,
            quote_type="EQUITY",
            price=price,
            change_amount=self._finite_float(row.get("price_change")),
            change_pct=self._finite_float(row.get("price_change_ratio_pct")),
            open_price=self._finite_float(row.get("open_price")),
            high=self._finite_float(row.get("high_price")),
            low=self._finite_float(row.get("low_price")),
            pre_close=self._finite_float(row.get("prev_price")),
            volume=volume,
            amount=self._finite_float(row.get("turnover")),
            pe_ratio=pe_ratio,
            pb_ratio=pb_ratio,
            provider_timestamp=provider_timestamp,
        )

    def _quote_from_etf_row(
        self,
        row: Dict[str, Any],
        *,
        provider_timestamp: Optional[str],
    ) -> UnifiedRealtimeQuote:
        price = self._finite_float(row.get("last_price"))
        if price is None or price <= 0:
            raise DataFetchError("HiThink ETF quote missing valid price")
        row_thscode = str(row.get("thscode") or "").strip().upper()
        code = str(row.get("ticker") or row_thscode.split(".", 1)[0]).strip()
        if not code:
            raise DataFetchError("HiThink ETF quote missing ticker")
        with self._lock:
            cached_name = self._names.get(code, "")
        volume_num = self._finite_float(row.get("volume"))
        volume = safe_int(volume_num) if volume_num is not None and volume_num >= 0 else None
        return UnifiedRealtimeQuote(
            code=code,
            name=cached_name,
            source=RealtimeSource.HITHINK,
            quote_type="ETF",
            price=price,
            change_amount=self._finite_float(row.get("price_change")),
            change_pct=self._finite_float(row.get("price_change_ratio_pct")),
            amplitude=self._finite_float(row.get("price_amplitude_ratio_pct")),
            turnover_rate=self._finite_float(row.get("turnover_ratio_pct")),
            open_price=self._finite_float(row.get("open_price")),
            high=self._finite_float(row.get("high_price")),
            low=self._finite_float(row.get("low_price")),
            pre_close=self._finite_float(row.get("prev_price")),
            volume=volume,
            amount=self._finite_float(row.get("turnover")),
            provider_timestamp=provider_timestamp,
        )

    def _load_stock_quotes(self, thscodes: Sequence[str]) -> Dict[str, UnifiedRealtimeQuote]:
        if not thscodes:
            return {}
        payload = self._request(
            _SNAPSHOT_PATH,
            {"thscodes": ",".join(thscodes)},
            capability="realtime_quote",
        )
        data = payload.get("data") or {}
        if not isinstance(data, dict):
            raise HiThinkRequestError("HiThink snapshot response data is invalid")
        items = data.get("item")
        if items is None:
            return {}
        if not isinstance(items, list):
            raise HiThinkRequestError("HiThink snapshot response has an invalid item list")
        provider_timestamp = self._ms_to_iso(data.get("timestamp"))
        requested = {item.upper() for item in thscodes}
        valuations = self._load_stock_valuations(thscodes)
        quotes: Dict[str, UnifiedRealtimeQuote] = {}
        for row in items:
            if not isinstance(row, dict):
                continue
            row_thscode = str(row.get("thscode") or "").strip().upper()
            if row_thscode not in requested:
                continue
            try:
                quote = self._quote_from_stock_row(
                    row,
                    provider_timestamp=provider_timestamp,
                    valuation=valuations.get(row_thscode),
                )
            except DataFetchError:
                continue
            quotes[quote.code] = quote
        now = time.monotonic()
        with self._lock:
            self._quote_cache.update({code: (now, quote) for code, quote in quotes.items()})
        return quotes

    def _load_etf_quotes(self, thscodes: Sequence[str]) -> Dict[str, UnifiedRealtimeQuote]:
        if not thscodes:
            return {}
        # NOTE: /api/fund/market/snapshot expects singular query param `thscode`.
        payload = self._request(
            _ETF_SNAPSHOT_PATH,
            {"thscode": ",".join(thscodes)},
            capability="realtime_quote",
        )
        data = payload.get("data") or {}
        if not isinstance(data, dict):
            raise HiThinkRequestError("HiThink ETF snapshot response data is invalid")
        items = data.get("item")
        if items is None:
            return {}
        if not isinstance(items, list):
            raise HiThinkRequestError("HiThink ETF snapshot response has an invalid item list")
        provider_timestamp = self._ms_to_iso(data.get("timestamp"))
        requested = {item.upper() for item in thscodes}
        quotes: Dict[str, UnifiedRealtimeQuote] = {}
        for row in items:
            if not isinstance(row, dict):
                continue
            row_thscode = str(row.get("thscode") or "").strip().upper()
            if row_thscode not in requested:
                continue
            try:
                quote = self._quote_from_etf_row(row, provider_timestamp=provider_timestamp)
            except DataFetchError:
                continue
            quotes[quote.code] = quote
        now = time.monotonic()
        with self._lock:
            self._quote_cache.update({code: (now, quote) for code, quote in quotes.items()})
        return quotes

    def get_realtime_quote(self, stock_code: str) -> UnifiedRealtimeQuote:
        thscode, code, is_etf = self._target_info(stock_code)
        with self._lock:
            cached = self._quote_cache.get(code)
            if cached and time.monotonic() - cached[0] < _QUOTE_CACHE_TTL_SECONDS:
                return deepcopy(cached[1])
        loader = self._load_etf_quotes if is_etf else self._load_stock_quotes
        quote = loader([thscode]).get(code)
        if quote is None:
            raise DataFetchError("HiThink quote unavailable for requested target")
        return deepcopy(quote)

    def prefetch_realtime_quotes(self, stock_codes: Sequence[str], batch_size: int = _MAX_BATCH_SIZE) -> int:
        stocks: List[str] = []
        etfs: List[str] = []
        for stock_code in stock_codes:
            try:
                thscode, _code, is_etf = self._target_info(stock_code)
            except DataFetchError:
                continue
            bucket = etfs if is_etf else stocks
            if thscode not in bucket:
                bucket.append(thscode)
        size = max(1, min(int(batch_size), _MAX_BATCH_SIZE))
        count = 0
        for loader, bucket in ((self._load_stock_quotes, stocks), (self._load_etf_quotes, etfs)):
            for start in range(0, len(bucket), size):
                try:
                    count += len(loader(bucket[start : start + size]))
                except DataFetchError:
                    continue
        return count

    def get_stock_name(self, stock_code: str) -> Optional[str]:
        try:
            thscode, code, is_etf = self._target_info(stock_code)
        except DataFetchError:
            return None
        with self._lock:
            cached = self._names.get(code)
            if cached:
                return cached
        if not self.is_available("stock_name"):
            return None
        asset_type = "fund-etf" if is_etf else "a-share"
        try:
            payload = self._request(
                _TICKER_SEARCH_PATH,
                {"q": thscode, "asset_type": asset_type, "limit": 10},
                capability="stock_name",
            )
        except DataFetchError:
            return None
        data = payload.get("data") or {}
        items = data.get("item") if isinstance(data, dict) else None
        if not isinstance(items, list):
            return None
        for row in items:
            if not isinstance(row, dict):
                continue
            row_thscode = str(row.get("thscode") or "").strip().upper()
            name = str(row.get("name") or "").strip()
            if row_thscode == thscode.upper() and name:
                with self._lock:
                    self._names[code] = name
                return name
        return None

    @staticmethod
    def _normalize_date_arg(value: Any) -> Optional[str]:
        raw = str(value).strip()
        if re.fullmatch(r"\d{8}", raw):
            normalized = f"{raw[:4]}-{raw[4:6]}-{raw[6:8]}"
        elif re.fullmatch(r"\d{4}-\d{2}-\d{2}", raw):
            normalized = raw
        else:
            return None
        try:
            datetime.strptime(normalized, "%Y-%m-%d")
        except ValueError:
            return None
        return normalized

    @staticmethod
    def _normalize_limit_time(value: Any) -> str:
        text = str(value or "").strip()
        if not text:
            return ""
        if re.fullmatch(r"\d{2}:\d{2}", text):
            return text.replace(":", "") + "00"
        if re.fullmatch(r"\d{2}:\d{2}:\d{2}", text):
            return text.replace(":", "")
        return text

    def get_main_indices(self, region: str = "cn") -> Optional[List[Dict[str, Any]]]:
        """Fetch main A-share index snapshots via HiThink."""
        if region != "cn" or not self.is_available("index_snapshot"):
            return None
        thscodes = [symbol for symbol, _, _ in _CN_MAIN_INDICES]
        try:
            payload = self._request(
                _INDEX_SNAPSHOT_PATH,
                {"thscodes": ",".join(thscodes)},
                capability="index_snapshot",
            )
        except DataFetchError:
            return None
        data = payload.get("data") or {}
        items = data.get("item") if isinstance(data, dict) else None
        if not isinstance(items, list) or not items:
            return None
        by_symbol: Dict[str, Dict[str, Any]] = {}
        for row in items:
            if not isinstance(row, dict):
                continue
            sym = str(row.get("thscode") or "").strip().upper()
            if sym:
                by_symbol[sym] = row
        results: List[Dict[str, Any]] = []
        for symbol, code, name in _CN_MAIN_INDICES:
            row = by_symbol.get(symbol)
            if not row:
                continue
            current = self._finite_float(row.get("last_price"))
            if current is None or current <= 0:
                continue
            prev_close = self._finite_float(row.get("prev_price")) or 0.0
            high = self._finite_float(row.get("high_price")) or 0.0
            low = self._finite_float(row.get("low_price")) or 0.0
            change = self._finite_float(row.get("price_change"))
            if change is None:
                change = current - prev_close if prev_close > 0 else 0.0
            change_pct = self._finite_float(row.get("price_change_ratio_pct"))
            if change_pct is None:
                change_pct = ((current / prev_close) - 1) * 100 if prev_close > 0 else 0.0
            amplitude = ((high - low) / prev_close * 100) if prev_close > 0 else 0.0
            results.append(
                {
                    "code": code,
                    "name": name,
                    "current": current,
                    "change": change,
                    "change_pct": change_pct,
                    "open": self._finite_float(row.get("open_price")) or 0.0,
                    "high": high,
                    "low": low,
                    "prev_close": prev_close,
                    "volume": self._finite_float(row.get("volume")) or 0.0,
                    "amount": self._finite_float(row.get("turnover")) or 0.0,
                    "amplitude": amplitude,
                }
            )
        if len(results) != len(_CN_MAIN_INDICES):
            logger.warning(
                "[HiThinkFetcher] incomplete index snapshots: %s/%s",
                len(results),
                len(_CN_MAIN_INDICES),
            )
            return None
        return results

    def get_belong_board(self, stock_code: str) -> Optional[List[Dict[str, Any]]]:
        """Fetch industry/concept/region boards for a single A-share stock."""
        try:
            thscode, _code = self._thscode(stock_code)
        except DataFetchError:
            return None
        if not self.is_available("belong_board"):
            return None
        try:
            payload = self._request(
                _BELONG_BOARD_PATH,
                {"thscode": thscode},
                capability="belong_board",
            )
        except DataFetchError:
            return None
        data = payload.get("data") or {}
        items = data.get("item") if isinstance(data, dict) else None
        if not isinstance(items, list):
            return None
        boards: List[Dict[str, Any]] = []
        for group in items:
            if not isinstance(group, dict):
                continue
            if str(group.get("thscode") or "").strip().upper() != thscode.upper():
                continue
            index_list = group.get("index_list")
            if not isinstance(index_list, list):
                continue
            for entry in index_list:
                if not isinstance(entry, dict):
                    continue
                name = str(entry.get("name") or "").strip()
                if not name:
                    continue
                board: Dict[str, Any] = {"name": name}
                code = str(entry.get("thscode") or "").strip()
                board_type = str(entry.get("type") or "").strip()
                if code:
                    board["code"] = code
                if board_type:
                    board["type"] = board_type
                boards.append(board)
        if not boards:
            return None
        # Put industry memberships first while preserving upstream order inside each group.
        boards.sort(key=lambda item: 0 if str(item.get("type") or "").strip().lower() == "industry" else 1)
        return boards

    def get_hot_stocks(self, n: int = 10) -> Optional[List[Dict[str, Any]]]:
        """Fetch THS A-share hot stocks list."""
        if not self.is_available("hot_stocks"):
            return None
        limit = max(1, min(int(n), _MAX_BATCH_SIZE))
        try:
            payload = self._request(
                _HOT_STOCK_LIST_PATH,
                {"period": "day", "limit": limit},
                capability="hot_stocks",
            )
        except DataFetchError:
            return None
        data = payload.get("data") or {}
        items = data.get("item") if isinstance(data, dict) else None
        if not isinstance(items, list) or not items:
            return None
        rows: List[Dict[str, Any]] = []
        for row in items[:limit]:
            if not isinstance(row, dict):
                continue
            code = str(row.get("ticker") or "").strip()
            if not code:
                thscode = str(row.get("thscode") or "").strip()
                code = thscode.split(".", 1)[0]
            rows.append(
                {
                    "rank": safe_int(row.get("rank")),
                    "code": code,
                    "name": str(row.get("name") or "").strip(),
                    "heat": str(row.get("heat") or "").strip(),
                    "rank_change": safe_int(row.get("rank_change")),
                    "rank_trend": str(row.get("rank_trend") or "").strip(),
                    "source": "同花顺热榜",
                }
            )
        return rows or None

    def get_limit_up_pool(
        self,
        date: Optional[str] = None,
        n: int = 20,
    ) -> Optional[List[Dict[str, Any]]]:
        """Fetch A-share limit-up pool ordered by consecutive boards descending.

        ``first_limit_time`` is normalized to ``HHMMSS`` to match AkShare.
        ``break_count`` preserves upstream ``null`` as ``None``.
        """
        if not self.is_available("limit_up_pool"):
            return None
        size = max(1, min(int(n), 200))
        params: Dict[str, Any] = {
            "page": 1,
            "size": size,
            "sort_field": "continue_day_cnt",
            "sort_dir": "desc",
        }
        if date is not None and str(date).strip() != "":
            normalized_date = self._normalize_date_arg(date)
            if normalized_date is None:
                return None
            params["date_ms"] = self._date_to_ms(normalized_date)
        try:
            payload = self._request(
                _LIMIT_UP_POOL_PATH,
                params,
                capability="limit_up_pool",
            )
        except DataFetchError:
            return None
        data = payload.get("data") or {}
        items = data.get("item") if isinstance(data, dict) else None
        if not isinstance(items, list) or not items:
            return None
        rows: List[Dict[str, Any]] = []
        for row in items[:size]:
            if not isinstance(row, dict):
                continue
            code = str(row.get("ticker") or "").strip()
            if not code:
                thscode = str(row.get("thscode") or "").strip()
                code = thscode.split(".", 1)[0]
            rows.append(
                {
                    "code": code,
                    "name": str(row.get("name") or "").strip(),
                    "change_pct": self._finite_float(row.get("price_change_ratio_pct")),
                    "price": self._finite_float(row.get("last_price")),
                    "amount": None,
                    "turnover_rate": None,
                    "seal_amount": self._finite_float(row.get("seal_money")),
                    "first_limit_time": self._normalize_limit_time(row.get("limit_up_time")),
                    "last_limit_time": "",
                    "break_count": safe_int(row.get("open_times")),
                    "limit_stat": str(row.get("continue_day_text") or "").strip(),
                    "consecutive_boards": safe_int(row.get("continue_day_cnt")),
                    "industry": "",
                    "limit_up_reason": str(row.get("limit_up_reason") or "").strip(),
                }
            )
        return rows or None

    def get_dragon_tiger_list(
        self,
        date: Optional[str] = None,
        board_type: str = "all",
    ) -> Optional[Dict[str, Any]]:
        """Fetch A-share dragon-tiger list (all / org / hot_money) with short TTL cache."""
        if board_type not in _VALID_DRAGON_TIGER_BOARDS or not self.is_available("dragon_tiger"):
            return None
        normalized_date = ""
        params: Dict[str, Any] = {"board_type": board_type}
        if date is not None and str(date).strip() != "":
            parsed = self._normalize_date_arg(date)
            if parsed is None:
                return None
            normalized_date = parsed
            params["date"] = parsed
        cache_key = (normalized_date, board_type)
        now = time.monotonic()
        with self._lock:
            cached = self._dragon_tiger_cache.get(cache_key)
            if cached and now < cached[0]:
                return deepcopy(cached[1])
        try:
            payload = self._request(
                _DRAGON_TIGER_LIST_PATH,
                params,
                capability="dragon_tiger",
            )
        except DataFetchError:
            return None
        data = payload.get("data")
        if not isinstance(data, dict):
            return None
        with self._lock:
            self._dragon_tiger_cache[cache_key] = (
                time.monotonic() + _DRAGON_TIGER_CACHE_TTL_SECONDS,
                deepcopy(data),
            )
        return data

    def get_stock_dragon_tiger_flag(
        self,
        stock_code: str,
        date: Optional[str] = None,
    ) -> Optional[Dict[str, Any]]:
        """Check whether an A-share stock appears on the latest dragon-tiger list."""
        try:
            thscode, pure_code = self._thscode(stock_code)
        except DataFetchError:
            return None
        data = self.get_dragon_tiger_list(date=date, board_type="all")
        if not isinstance(data, dict):
            return None
        items = data.get("stock_items")
        if not isinstance(items, list):
            return None
        trade_date = str(data.get("trade_date") or "").strip() or None
        matches: List[Dict[str, Any]] = []
        for row in items:
            if not isinstance(row, dict):
                continue
            row_thscode = str(row.get("thscode") or "").strip().upper()
            row_ticker = str(row.get("ticker") or "").strip()
            if row_thscode == thscode if row_thscode else row_ticker == pure_code:
                matches.append(row)
        if not matches:
            return {
                "trade_date": trade_date,
                "is_on_list": False,
                "recent_count": 0,
            }
        # Prefer the row with the largest absolute net value to avoid double-counting overlapping 1-day/3-day rows.
        primary = max(
            matches,
            key=lambda row: abs(safe_float(row.get("net_value")) or 0.0),
        )
        return {
            "trade_date": trade_date,
            "is_on_list": True,
            "recent_count": len(matches),
            "latest_date": trade_date,
            "net_value": safe_float(primary.get("net_value")),
            "buy_value": safe_float(primary.get("buy_value")),
            "sell_value": safe_float(primary.get("sell_value")),
            "org_net_value": safe_float(primary.get("org_net_value")),
            "hot_money_net_value": safe_float(primary.get("hot_money_net_value")),
            "range_days": safe_int(primary.get("range_days")),
            "hot_rank": safe_int(primary.get("hot_rank")),
        }

    @staticmethod
    def _candidate_report_periods(reference_date: Optional[Any] = None) -> List[str]:
        """Return candidate ``YYYY-Q`` periods ordered from newest likely published to fallback."""
        if reference_date is not None and hasattr(reference_date, "year") and hasattr(reference_date, "month"):
            year, month = int(reference_date.year), int(reference_date.month)
        else:
            now = datetime.now(_SHANGHAI)
            year, month = now.year, now.month
        if month <= 3:
            pairs = ((year - 1, 4), (year - 1, 3))
        elif month == 4:
            pairs = ((year, 1), (year - 1, 4), (year - 1, 3))
        elif month <= 7:
            pairs = ((year, 1), (year - 1, 4))
        elif month <= 9:
            pairs = ((year, 2), (year, 1))
        else:
            pairs = ((year, 3), (year, 2))
        return [f"{y}-{q}" for y, q in pairs]

    @staticmethod
    def _normalize_financial_indicators_payload(
        data: Dict[str, Any],
        report_period: str,
    ) -> Optional[Dict[str, Any]]:
        """Flatten Fuyao five-ability financial indicator payload into normalized ratios."""
        abilities = data.get("abilities")
        if not isinstance(abilities, list) or not abilities:
            return None
        metrics: Dict[str, Any] = {}
        for ability in abilities:
            if not isinstance(ability, dict):
                continue
            indicators = ability.get("indicators")
            if not isinstance(indicators, list):
                continue
            for item in indicators:
                if not isinstance(item, dict):
                    continue
                target_key = _FINANCIAL_METRIC_MAP.get(str(item.get("index_id") or "").strip())
                if not target_key:
                    continue
                val = safe_float(item.get("value"))
                if val is not None and math.isfinite(val):
                    metrics[target_key] = round(val, 4)
        if not metrics:
            return None
        period = str(data.get("report") or report_period).strip()
        metrics["report_period"] = period
        if _REPORT_PERIOD_RE.match(period):
            year_s, q_s = period.split("-", 1)
            suffix = _QUARTER_END_DATES.get(int(q_s))
            if suffix:
                metrics["report_date"] = f"{year_s}-{suffix}"
        return metrics

    def get_financial_summary(
        self,
        stock_code: str,
        reference_date: Optional[Any] = None,
    ) -> Optional[Dict[str, Any]]:
        """Fetch latest published A-share financial indicator summary."""
        try:
            self._thscode(stock_code)
        except DataFetchError:
            return None
        if not self.is_available("financial_indicators"):
            return None
        for period in self._candidate_report_periods(reference_date):
            raw = self.get_financial_indicators(stock_code, period)
            if not isinstance(raw, dict):
                # Stop early if capability was just disabled (auth/permission/daily quota).
                if not self.is_available("financial_indicators"):
                    return None
                continue
            normalized = self._normalize_financial_indicators_payload(raw, period)
            if normalized:
                return normalized
        return None

    def get_financial_indicators(
        self,
        stock_code: str,
        report: str,
    ) -> Optional[Dict[str, Any]]:
        """Fetch five-dimension financial indicators for one A-share report period."""
        report_str = str(report or "").strip()
        if not _REPORT_PERIOD_RE.match(report_str):
            return None
        try:
            thscode, _code = self._thscode(stock_code)
        except DataFetchError:
            return None
        if not self.is_available("financial_indicators"):
            return None
        try:
            payload = self._request(
                _FINANCIAL_INDICATORS_PATH,
                {"thscode": thscode, "report": report_str},
                capability="financial_indicators",
            )
        except DataFetchError:
            return None
        data = payload.get("data")
        return data if isinstance(data, dict) else None

    def get_stock_notices(
        self,
        stock_code: str,
        limit: int = 10,
    ) -> Optional[List[Dict[str, Any]]]:
        """Fetch recent official A-share announcements (``None`` on failure/unsupported)."""
        try:
            thscode, _code = self._thscode(stock_code)
        except DataFetchError:
            return None
        if not self.is_available("stock_notices"):
            return None
        size = max(1, min(int(limit), _MAX_BATCH_SIZE))
        try:
            payload = self._request(
                _NOTICE_LIST_PATH,
                {"thscode": thscode, "ctime": "0", "limit": size, "classify": "all"},
                capability="stock_notices",
            )
        except DataFetchError:
            return None
        data = payload.get("data") or {}
        items = data.get("items") if isinstance(data, dict) else None
        if not isinstance(items, list):
            return None
        rows: List[Dict[str, Any]] = []
        for row in items[:size]:
            if not isinstance(row, dict):
                continue
            title = str(row.get("title") or "").strip()
            if not title:
                continue
            rows.append(
                {
                    "seq": str(row.get("seq") or "").strip(),
                    "title": title,
                    "published_date": str(row.get("date") or "").strip() or None,
                    "url": str(row.get("pc_url") or "").strip(),
                    "source": "同花顺公告",
                }
            )
        return rows

    def get_stock_news(
        self,
        stock_code: str,
        size: int = 10,
    ) -> Optional[List[Dict[str, Any]]]:
        """Fetch recent news for an A-share stock or ETF (``None`` on failure/unsupported)."""
        try:
            thscode, _code, is_etf = self._target_info(stock_code)
        except DataFetchError:
            return None
        limit = max(1, min(int(size), _MAX_BATCH_SIZE))
        if is_etf:
            capability = "fund_news"
            path = _FUND_NEWS_LIST_PATH
            params: Dict[str, Any] = {"thscode": thscode, "limit": limit}
        else:
            capability = "stock_news"
            path = _STOCK_NEWS_TIMELINE_PATH
            params = {"thscode": thscode, "offset": "first", "size": limit}
        if not self.is_available(capability):
            return None
        try:
            payload = self._request(path, params, capability=capability)
        except DataFetchError:
            return None
        data = payload.get("data") or {}
        if not isinstance(data, dict):
            return None
        # Fund news uses singular `data.item`; stock timeline uses plural `data.items`.
        items = data.get("item" if is_etf else "items")
        if not isinstance(items, list):
            return None
        rows: List[Dict[str, Any]] = []
        for row in items[:limit]:
            if not isinstance(row, dict):
                continue
            title = str(row.get("title") or "").strip()
            if not title:
                continue
            url = str(row.get("url" if is_etf else "jump_url") or "").strip()
            source = str(row.get("source") or "").strip() or "同花顺资讯"
            summary = str(row.get("summary") or "").strip()
            published_date = self._ms_to_date(row.get("publish_time_ms"))
            rows.append(
                {
                    "id": str(row.get("id") or "").strip(),
                    "title": title,
                    "summary": summary,
                    "source": source,
                    "url": url,
                    "published_date": published_date,
                }
            )
        return rows

    def get_news_flash(
        self,
        tag_id: int = 21103,
        limit: int = 20,
    ) -> Optional[List[Dict[str, Any]]]:
        """Fetch latest market news flashes for a documented ``tag_id``."""
        if tag_id not in _VALID_FLASH_TAG_IDS or not self.is_available("news_flash"):
            return None
        try:
            payload = self._request(
                _NEWS_FLASH_LIST_PATH,
                {"tag_id": int(tag_id), "seq": "0"},
                capability="news_flash",
            )
        except DataFetchError:
            return None
        data = payload.get("data") or {}
        items = data.get("items") if isinstance(data, dict) else None
        if not isinstance(items, list):
            return None
        cap = max(1, min(int(limit), _MAX_BATCH_SIZE))
        rows: List[Dict[str, Any]] = []
        for row in items[:cap]:
            if not isinstance(row, dict):
                continue
            title = str(row.get("title") or "").strip()
            if not title:
                continue
            rows.append(
                {
                    "id": str(row.get("id") or "").strip(),
                    "seq": str(row.get("seq") or "").strip(),
                    "title": title,
                    "summary": str(row.get("summary") or "").strip(),
                    "url": str(row.get("encoded_url") or "").strip(),
                    "published_date": self._ms_to_date(row.get("create_time_ms")),
                    "source": "同花顺快讯",
                }
            )
        return rows
