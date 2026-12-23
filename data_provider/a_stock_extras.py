# -*- coding: utf-8 -*-
"""Zero-auth A-share backup and enrichment helpers.

Adapted from simonlin1212/a-stock-data (Apache-2.0):
- Tencent capital flow (stock + ETF, up to 50 trading days)
- Tencent sector / concept rankings and stock belong boards (Eastmoney backup)
- Local CYQ chip distribution computed from forward-adjusted OHLC + turnover
- Eastmoney datacenter (serialized/throttled via ``em_get``): lockup expiry,
  shareholder count changes, and margin trading balance
- THS (basic.10jqka.com.cn) consensus EPS forecast via stdlib HTMLParser

All functions are read-only, fail-open (never raise on upstream outages when
wrapped by callers), and never log credentials.
"""

from __future__ import annotations

import logging
import math
import random
import re
import threading
import time
from datetime import date, datetime, timedelta
from html.parser import HTMLParser
from typing import Any, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from .base import _is_etf_code, is_bse_code, normalize_stock_code
from .realtime_types import ChipDistribution

logger = logging.getLogger(__name__)

_SHANGHAI = ZoneInfo("Asia/Shanghai")
_DEFAULT_UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/126.0.0.0 Safari/537.36"
)
_TENCENT_STOCK_API = "https://proxy.finance.qq.com"
_TENCENT_RANK_BASE = "https://proxy.finance.qq.com/cgi/cgi-bin/rank"
_EM_DATACENTER_URL = "https://datacenter-web.eastmoney.com/api/data/v1/get"
_THS_WORTH_URL = "https://basic.10jqka.com.cn/new/{code}/worth.html"

# Eastmoney rate-limit guard: serialize requests with >=1.0s spacing + jitter.
_EM_MIN_INTERVAL = 1.0
_em_lock = threading.Lock()
_em_last_call = 0.0
_em_session = requests.Session()
_em_session.headers.update({"User-Agent": _DEFAULT_UA})
try:
    _em_adapter = HTTPAdapter(
        max_retries=Retry(
            total=2,
            connect=2,
            backoff_factor=0.5,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["GET"],
        )
    )
    _em_session.mount("https://", _em_adapter)
    _em_session.mount("http://", _em_adapter)
except Exception:
    pass

_qq_session = requests.Session()
_qq_session.headers.update({"User-Agent": _DEFAULT_UA})
try:
    _qq_adapter = HTTPAdapter(
        max_retries=Retry(
            total=2,
            connect=2,
            backoff_factor=0.3,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["GET"],
        )
    )
    _qq_session.mount("https://", _qq_adapter)
except Exception:
    pass


def _cn_today() -> date:
    return datetime.now(_SHANGHAI).date()


def _safe_float(value: Any) -> Optional[float]:
    if value is None or isinstance(value, bool):
        return None
    text = str(value).strip().replace(",", "").replace("%", "")
    if not text or text in ("-", "--", "None", "null"):
        return None
    try:
        parsed = float(text)
    except ValueError:
        return None
    return parsed if math.isfinite(parsed) else None


def _safe_int(value: Any) -> Optional[int]:
    parsed = _safe_float(value)
    return int(parsed) if parsed is not None else None


def _cn_prefix(code: str) -> str:
    raw = str(code or "").strip().lower()
    if raw.startswith(("sh", "sz", "bj")) and len(raw) >= 8 and raw[2:8].isdigit():
        return raw[:2]
    if raw.endswith(".sh") or raw.endswith(".ss"):
        return "sh"
    if raw.endswith(".sz"):
        return "sz"
    if raw.endswith(".bj"):
        return "bj"
    norm = normalize_stock_code(code)
    if is_bse_code(norm) or norm.startswith(("4", "8", "92")):
        return "bj"
    if norm.startswith(("5", "6", "9")):
        return "sh"
    return "sz"


def _to_qq_symbol(stock_code: str) -> Optional[str]:
    norm = normalize_stock_code(stock_code)
    if len(norm) != 6 or not norm.isdigit():
        return None
    prefix = _cn_prefix(stock_code)
    if prefix not in ("sh", "sz", "bj"):
        return None
    return f"{prefix}{norm}"


def _em_get(
    url: str,
    *,
    params: Optional[Dict[str, Any]] = None,
    headers: Optional[Dict[str, str]] = None,
    timeout: float = 10.0,
) -> requests.Response:
    """Serialized, rate-limited GET for Eastmoney HTTP endpoints."""
    global _em_last_call
    with _em_lock:
        wait = _EM_MIN_INTERVAL - (time.monotonic() - _em_last_call)
        if wait > 0:
            time.sleep(wait + random.uniform(0.1, 0.35))
        try:
            return _em_session.get(url, params=params, headers=headers, timeout=timeout)
        finally:
            _em_last_call = time.monotonic()


def _eastmoney_datacenter(
    report_name: str,
    *,
    filter_str: str,
    page_size: int = 20,
    sort_columns: str = "",
    sort_types: str = "-1",
    timeout: float = 10.0,
) -> List[Dict[str, Any]]:
    params = {
        "reportName": report_name,
        "columns": "ALL",
        "filter": filter_str,
        "pageNumber": "1",
        "pageSize": str(max(1, min(int(page_size), 50))),
        "sortColumns": sort_columns,
        "sortTypes": sort_types,
        "source": "WEB",
        "client": "WEB",
    }
    response = _em_get(_EM_DATACENTER_URL, params=params, timeout=timeout)
    response.raise_for_status()
    payload = response.json()
    result = payload.get("result") if isinstance(payload, dict) else None
    rows = result.get("data") if isinstance(result, dict) else None
    return rows if isinstance(rows, list) else []


def _format_src_date(raw: Any) -> Optional[str]:
    text = str(raw or "").strip()
    if len(text) == 8 and text.isdigit():
        return f"{text[:4]}-{text[4:6]}-{text[6:8]}"
    if re.match(r"^\d{4}-\d{2}-\d{2}", text):
        return text[:10]
    return None


# ---------------------------------------------------------------------------
# Tencent backup endpoints (capital flow / sector rankings / belong boards)
# ---------------------------------------------------------------------------

def fetch_tencent_capital_flow(stock_code: str, days: int = 15, timeout: float = 8.0) -> Optional[Dict[str, Any]]:
    """Fetch A-share/ETF main capital flow backup from Tencent (yuan)."""
    symbol = _to_qq_symbol(stock_code)
    if not symbol or symbol.startswith("bj"):
        return None
    n_days = max(1, min(int(days), 50))
    url = f"{_TENCENT_STOCK_API}/cgi/cgi-bin/fundflow/hsfundtab"
    response = _qq_session.get(
        url,
        params={
            "code": symbol,
            "type": "historyFundFlow,todayFundFlow,fiveDayFundFlow",
            "klineNeedDay": n_days,
        },
        headers={"Referer": "https://gu.qq.com/"},
        timeout=timeout,
    )
    response.raise_for_status()
    payload = response.json()
    data = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(data, dict):
        return None
    hist_node = data.get("historyFundFlow")
    hist = hist_node.get("oneDayKlineList") if isinstance(hist_node, dict) else None
    if not isinstance(hist, list) or not hist:
        return None
    today_node = data.get("todayFundFlow")
    today = today_node if isinstance(today_node, dict) else {}
    if today and str(today.get("stockCode") or "").strip() not in ("", symbol):
        return None

    rows: List[Tuple[str, float]] = []
    seen_dates = set()
    for item in hist:
        if not isinstance(item, dict):
            continue
        day = _format_src_date(item.get("date"))
        main_net = _safe_float(item.get("mainNetIn"))
        if not day or main_net is None or day in seen_dates:
            continue
        seen_dates.add(day)
        rows.append((day, main_net))
    if not rows:
        return None
    rows.sort(key=lambda pair: pair[0])

    latest_date, latest_main = rows[-1]
    inflow_5d = sum(v for _, v in rows[-5:]) if len(rows) >= 5 else None
    inflow_10d = sum(v for _, v in rows[-10:]) if len(rows) >= 10 else None
    stock_flow: Dict[str, Any] = {
        "main_net_inflow": round(latest_main, 2),
        "inflow_5d": round(inflow_5d, 2) if inflow_5d is not None else None,
        "inflow_10d": round(inflow_10d, 2) if inflow_10d is not None else None,
        "trade_date": latest_date,
        "source": "tencent",
    }

    # Attach 4-tier breakdown only when date & mainNetIn agree with history's latest row.
    recent = (data.get("fiveDayFundFlow") or {}).get("DayMainNetInList")
    if isinstance(recent, list) and recent and isinstance(today, dict):
        last_recent = recent[-1] if isinstance(recent[-1], dict) else {}
        recent_date = _format_src_date(last_recent.get("date"))
        recent_main = _safe_float(last_recent.get("mainNetIn"))
        today_main = _safe_float(today.get("mainNetIn"))
        if (
            recent_date == latest_date
            and recent_main is not None
            and today_main is not None
            and abs(recent_main - latest_main) < 1.0
            and abs(today_main - latest_main) < 1.0
        ):
            for dest, src in (
                ("super_net", "superFlow"),
                ("big_net", "bigFlow"),
                ("mid_net", "normalFlow"),
                ("small_net", "smallFlow"),
            ):
                val = _safe_float(today.get(src))
                if val is not None:
                    stock_flow[dest] = round(val, 2)

    return {
        "stock_flow": stock_flow,
        "source_chain": [{"provider": "tencent_capital_flow", "result": "ok"}],
        "errors": [],
    }


def _fetch_tencent_rank_all(
    board_type: str,
    *,
    page_size: int = 100,
    timeout: float = 10.0,
) -> Dict[str, Dict[str, Any]]:
    url = f"{_TENCENT_RANK_BASE}/pt/getRank"
    headers = {"Referer": "https://stockapp.finance.qq.com/"}
    for _ in range(3):
        found: Dict[str, Dict[str, Any]] = {}
        total: Optional[int] = None
        offset = 0
        while total is None or offset < total:
            response = _qq_session.get(
                url,
                params={
                    "board_type": board_type,
                    "sort_type": "priceRatio",
                    "direct": "down",
                    "offset": offset,
                    "count": page_size,
                },
                headers=headers,
                timeout=timeout,
            )
            response.raise_for_status()
            payload = response.json()
            data = payload.get("data") if isinstance(payload, dict) else None
            if not isinstance(data, dict) or payload.get("code") != 0:
                return {}
            count = _safe_int(data.get("total"))
            batch = data.get("rank_list")
            if not count or not isinstance(batch, list) or not batch:
                break
            if total is not None and count != total:
                break
            total = count
            for rec in batch:
                if isinstance(rec, dict) and rec.get("code"):
                    found[str(rec["code"])] = rec
            if offset + len(batch) >= total:
                offset = total
            else:
                offset += max(1, len(batch) * 4 // 5)
        if total and len(found) == total:
            return found
    return {}


def fetch_tencent_board_rankings(
    kind: str = "industry",
    n: int = 5,
    *,
    specific_themes: bool = False,
    timeout: float = 10.0,
) -> Optional[Tuple[List[Dict[str, Any]], List[Dict[str, Any]]]]:
    """Fetch SW-industry or concept rankings backup from Tencent."""
    from .board_rankings import is_broad_hotspot_board

    board_map = {"industry": "hy", "concept": "gn"}
    board_type = board_map.get(kind)
    if not board_type:
        return None
    limit = max(1, int(n))
    found = _fetch_tencent_rank_all(board_type, timeout=timeout)
    if not found:
        return None
    rows: List[Dict[str, Any]] = []
    for rec in found.values():
        name = str(rec.get("name") or "").strip()
        change_pct = _safe_float(rec.get("zdf"))
        if not name or change_pct is None:
            continue
        if specific_themes and kind == "concept" and is_broad_hotspot_board(name):
            continue
        breadth = re.fullmatch(r"([0-9]+)/([0-9]+)", str(rec.get("zgb") or ""))
        leader = rec.get("lzg") if isinstance(rec.get("lzg"), dict) else {}
        rows.append(
            {
                "name": name,
                "code": str(rec.get("code") or "").strip(),
                "change_pct": round(change_pct, 2),
                "main_net_wan": _safe_float(rec.get("zljlr")),
                "up_count": int(breadth.group(1)) if breadth else None,
                "total_count": int(breadth.group(2)) if breadth else None,
                "leader_name": str(leader.get("name") or "").strip() or None,
                "source": "tencent",
            }
        )
    if not rows:
        return None
    rows.sort(key=lambda item: item["change_pct"], reverse=True)
    if specific_themes and kind == "concept":
        top = [r for r in rows if r["change_pct"] > 0][:limit]
        bottom = list(reversed([r for r in rows if r["change_pct"] < 0][-limit:]))
        return (top, bottom) if (top or bottom) else None
    top = rows[:limit]
    bottom = list(reversed(rows[-limit:]))
    return top, bottom


def fetch_tencent_belong_boards(stock_code: str, timeout: float = 8.0) -> Optional[List[Dict[str, Any]]]:
    """Fetch stock belong boards (industry first, then concept, then area) from Tencent."""
    symbol = _to_qq_symbol(stock_code)
    if not symbol or _is_etf_code(stock_code):
        return None
    url = f"{_TENCENT_STOCK_API}/ifzqgtimg/appstock/app/stockinfo/plateNew"
    response = _qq_session.get(
        url,
        params={"code": symbol, "app": "wzq", "zdf": "1"},
        headers={"Referer": "https://gu.qq.com/"},
        timeout=timeout,
    )
    response.raise_for_status()
    payload = response.json()
    data = payload.get("data") if isinstance(payload, dict) else None
    if not isinstance(data, dict) or payload.get("code") != 0:
        return None
    rows: List[Dict[str, Any]] = []
    seen = set()
    # Match HiThink ordering: industry first, then concept, then region/area.
    for board_type, key in (
        ("industry", "industry"),
        ("industry", "plate"),
        ("concept", "concept"),
        ("area", "area"),
    ):
        items = data.get(key)
        if not isinstance(items, list):
            continue
        for rec in items:
            if not isinstance(rec, dict):
                continue
            name = str(rec.get("name") or "").strip()
            code = str(rec.get("id") or "").strip()
            dedup_key = (board_type, code or name)
            if not name or dedup_key in seen:
                continue
            seen.add(dedup_key)
            rows.append(
                {
                    "name": name,
                    "code": code,
                    "type": board_type,
                    "change_pct": _safe_float(rec.get("zdf")),
                }
            )
    return rows or None


# ---------------------------------------------------------------------------
# Local CYQ chip distribution (Tencent qfq daily bars + turnover rate)
# ---------------------------------------------------------------------------

def _triangular_weights(grid: np.ndarray, low: float, high: float, avg: float) -> np.ndarray:
    w = np.zeros_like(grid)
    if not np.isfinite([low, high, avg]).all() or high < low:
        return w
    if high - low < 1e-9:
        w[int(np.argmin(np.abs(grid - low)))] = 1.0
        return w
    avg = min(max(avg, low), high)
    left = (grid >= low) & (grid <= avg)
    right = (grid > avg) & (grid <= high)
    if avg - low > 1e-9:
        w[left] = (grid[left] - low) / (avg - low)
    else:
        w[left] = 1.0
    if high - avg > 1e-9:
        w[right] = (high - grid[right]) / (high - avg)
    else:
        w[right] = 1.0
    total = float(w.sum())
    if total > 0:
        return w / total
    # Narrow bars narrower than grid step must still apply turnover decay.
    w[int(np.argmin(np.abs(grid - avg)))] = 1.0
    return w


def compute_local_cyq(
    df: pd.DataFrame,
    code: str,
    *,
    grid_size: int = 300,
    decay: float = 1.0,
) -> Optional[ChipDistribution]:
    """Compute CYQ chip distribution locally from forward-adjusted OHLC + turnover (%)."""
    if df is None or df.empty:
        return None
    need = {"date", "high", "low", "close", "turn"}
    if not need.issubset(df.columns):
        return None
    work = df.dropna(subset=["date", "high", "low", "close", "turn"]).copy()
    for col in ("high", "low", "close", "turn"):
        work[col] = pd.to_numeric(work[col], errors="coerce")
    work = work.dropna(subset=["high", "low", "close", "turn"])
    work = work[(work["high"] > 0) & (work["low"] > 0) & (work["close"] > 0)]
    if len(work) < 10:
        return None
    work = work.sort_values("date", ascending=True).reset_index(drop=True)

    lo, hi = float(work["low"].min()), float(work["high"].max())
    pad = (hi - lo) * 0.02 or max(lo * 0.02, 0.01)
    grid = np.linspace(lo - pad, hi + pad, max(50, int(grid_size)))

    chips: Optional[np.ndarray] = None
    for row in work.itertuples(index=False):
        turnover = min(max(float(row.turn) / 100.0 * float(decay), 0.0), 1.0)
        avg = (float(row.high) + float(row.low) + float(row.close)) / 3.0
        weights = _triangular_weights(grid, float(row.low), float(row.high), avg)
        if float(weights.sum()) <= 0:
            continue
        if chips is None:
            # Seed the first day with 100% of float so early low-turnover days are not wiped out.
            chips = weights.copy()
        else:
            chips = chips * (1.0 - turnover) + weights * turnover
    if chips is None:
        return None
    total = float(chips.sum())
    if total <= 0 or not math.isfinite(total):
        return None
    chips = chips / total

    latest_price = float(work["close"].iloc[-1])
    latest_date = str(work["date"].iloc[-1])[:10]
    cum = np.cumsum(chips)

    def _price_at(q: float) -> float:
        return float(np.interp(q, cum, grid))

    p05, p15, p85, p95 = (_price_at(q) for q in (0.05, 0.15, 0.85, 0.95))
    conc_90 = (p95 - p05) / (p95 + p05) if (p95 + p05) > 0 else 0.0
    conc_70 = (p85 - p15) / (p85 + p15) if (p85 + p15) > 0 else 0.0
    avg_cost = float((grid * chips).sum())
    profit_ratio = float(chips[grid <= latest_price].sum())

    return ChipDistribution(
        code=normalize_stock_code(code),
        date=latest_date,
        source="local_cyq",
        profit_ratio=round(max(0.0, min(1.0, profit_ratio)), 4),
        avg_cost=round(avg_cost, 4),
        cost_90_low=round(p05, 4),
        cost_90_high=round(p95, 4),
        concentration_90=round(max(0.0, conc_90), 4),
        cost_70_low=round(p15, 4),
        cost_70_high=round(p85, 4),
        concentration_70=round(max(0.0, conc_70), 4),
    )


def fetch_local_cyq_distribution(
    stock_code: str,
    *,
    days: int = 150,
    timeout: float = 8.0,
) -> Optional[ChipDistribution]:
    """Fetch Tencent qfq daily bars with turnover rate and compute local CYQ."""
    norm = normalize_stock_code(stock_code)
    if _is_etf_code(norm):
        return None
    symbol = _to_qq_symbol(stock_code)
    if not symbol or symbol.startswith("bj"):
        return None
    url = f"{_TENCENT_STOCK_API}/ifzqgtimg/appstock/app/newfqkline/get"
    response = _qq_session.get(
        url,
        params={"param": f"{symbol},day,,,{max(30, min(int(days), 320))},qfq"},
        headers={"Referer": "https://gu.qq.com/"},
        timeout=timeout,
    )
    response.raise_for_status()
    payload = response.json()
    node = ((payload.get("data") or {}).get(symbol) or {}) if isinstance(payload, dict) else {}
    raw_rows = node.get("qfqday") or node.get("day")
    if not isinstance(raw_rows, list) or not raw_rows:
        return None

    records: List[Dict[str, Any]] = []
    for row in raw_rows:
        if not isinstance(row, list) or len(row) < 8:
            continue
        day = _format_src_date(row[0])
        close = _safe_float(row[2])
        high = _safe_float(row[3])
        low = _safe_float(row[4])
        turn = _safe_float(row[7])
        if day and close and high and low and turn is not None and turn >= 0:
            records.append(
                {
                    "date": day,
                    "high": high,
                    "low": low,
                    "close": close,
                    "turn": turn,
                }
            )
    if not records:
        return None
    return compute_local_cyq(pd.DataFrame(records), norm)


# ---------------------------------------------------------------------------
# Fundamental risk & consensus enrichments (lockup / holders / margin / EPS)
# ---------------------------------------------------------------------------

def fetch_lockup_expiry(
    stock_code: str,
    *,
    reference_date: Optional[date] = None,
    forward_days: int = 90,
    timeout: float = 8.0,
) -> Optional[Dict[str, Any]]:
    """Fetch upcoming restricted-share unlock events within ``forward_days``."""
    norm = normalize_stock_code(stock_code)
    if len(norm) != 6 or not norm.isdigit() or _is_etf_code(norm):
        return None
    today = reference_date or _cn_today()
    end_date = today + timedelta(days=max(1, int(forward_days)))
    rows = _eastmoney_datacenter(
        "RPT_LIFT_STAGE",
        filter_str=(
            f'(SECURITY_CODE="{norm}")'
            f"(FREE_DATE>='{today.isoformat()}')"
            f"(FREE_DATE<='{end_date.isoformat()}')"
        ),
        page_size=10,
        sort_columns="FREE_DATE",
        sort_types="1",
        timeout=timeout,
    )
    upcoming: List[Dict[str, Any]] = []
    for row in rows:
        if not isinstance(row, dict):
            continue
        free_date = _format_src_date(row.get("FREE_DATE"))
        if not free_date:
            continue
        ratio_raw = _safe_float(row.get("FREE_RATIO"))
        upcoming.append(
            {
                "date": free_date,
                "type": str(row.get("FREE_SHARES_TYPE") or "").strip(),
                "shares_wan": _safe_float(row.get("FREE_SHARES")),
                "able_shares_wan": _safe_float(row.get("ABLE_FREE_SHARES")),
                "ratio_pct": round(ratio_raw * 100.0, 2) if ratio_raw is not None else None,
            }
        )
    return {
        "window_days": int(forward_days),
        "upcoming_count": len(upcoming),
        "upcoming": upcoming[:5],
        "source": "eastmoney_datacenter",
    }


def fetch_holder_num_change(
    stock_code: str,
    *,
    page_size: int = 4,
    timeout: float = 8.0,
) -> Optional[Dict[str, Any]]:
    """Fetch latest quarterly shareholder count and QoQ change."""
    norm = normalize_stock_code(stock_code)
    if len(norm) != 6 or not norm.isdigit() or _is_etf_code(norm):
        return None
    rows = _eastmoney_datacenter(
        "RPT_HOLDERNUMLATEST",
        filter_str=f'(SECURITY_CODE="{norm}")',
        page_size=page_size,
        sort_columns="END_DATE",
        sort_types="-1",
        timeout=timeout,
    )
    if not rows:
        return None
    latest = rows[0] if isinstance(rows[0], dict) else {}
    holder_num = _safe_int(latest.get("HOLDER_NUM"))
    if holder_num is None:
        return None
    return {
        "date": _format_src_date(latest.get("END_DATE")),
        "holder_num": holder_num,
        "change_num": _safe_int(latest.get("HOLDER_NUM_CHANGE")),
        "change_ratio_pct": _safe_float(latest.get("HOLDER_NUM_RATIO")),
        "avg_free_shares": _safe_float(
            latest.get("AVG_FREE_SHARES")
            if latest.get("AVG_FREE_SHARES") is not None
            else latest.get("AVG_HOLD_NUM")
        ),
        "avg_market_cap": _safe_float(latest.get("AVG_MARKET_CAP")),
        "source": "eastmoney_datacenter",
    }


def fetch_margin_trading(
    stock_code: str,
    *,
    page_size: int = 5,
    timeout: float = 8.0,
) -> Optional[Dict[str, Any]]:
    """Fetch latest margin trading balance (融资融券) and 1-day delta."""
    norm = normalize_stock_code(stock_code)
    if len(norm) != 6 or not norm.isdigit() or _is_etf_code(norm):
        return None
    rows = _eastmoney_datacenter(
        "RPTA_WEB_RZRQ_GGMX",
        filter_str=f'(SCODE="{norm}")',
        page_size=page_size,
        sort_columns="DATE",
        sort_types="-1",
        timeout=timeout,
    )
    if not rows:
        return None
    latest = rows[0] if isinstance(rows[0], dict) else {}
    rzye = _safe_float(latest.get("RZYE"))
    if rzye is None:
        return None
    prev_rzye = _safe_float(rows[1].get("RZYE")) if len(rows) >= 2 and isinstance(rows[1], dict) else None
    return {
        "date": _format_src_date(latest.get("DATE")),
        "margin_balance": round(rzye, 2),
        "margin_balance_delta": round(rzye - prev_rzye, 2) if prev_rzye is not None else None,
        "margin_buy": _safe_float(latest.get("RZMRE")),
        "short_balance": _safe_float(latest.get("RQYE")),
        "margin_ratio_pct": _safe_float(latest.get("RZYEZB")),
        "source": "eastmoney_datacenter",
    }


class _ThsTableParser(HTMLParser):
    """Extract HTML tables together with their immediate preceding non-table text."""

    def __init__(self) -> None:
        super().__init__()
        self.tables: List[Tuple[str, List[List[str]]]] = []
        self._table_depth = 0
        self._in_row = False
        self._in_cell = False
        self._skip_depth = 0
        self._pre_text_buf: List[str] = []
        self._cur_heading = ""
        self._cur_table: List[List[str]] = []
        self._cur_row: List[str] = []
        self._cur_cell: List[str] = []

    def handle_starttag(self, tag: str, attrs: List[Tuple[str, Optional[str]]]) -> None:
        if tag in ("script", "style"):
            self._skip_depth += 1
        elif tag == "table":
            if self._table_depth == 0:
                self._cur_table = []
                # Capture the text immediately preceding this table (e.g. "单位：元 汇总--预测年报每股收益").
                self._cur_heading = " ".join("".join(self._pre_text_buf).split())[-160:]
                self._pre_text_buf = []
            self._table_depth += 1
        elif tag == "tr" and self._table_depth == 1:
            self._in_row = True
            self._cur_row = []
        elif tag in ("td", "th") and self._in_row:
            self._in_cell = True
            self._cur_cell = []

    def handle_endtag(self, tag: str) -> None:
        if tag in ("script", "style") and self._skip_depth > 0:
            self._skip_depth -= 1
        elif tag in ("td", "th") and self._in_cell:
            self._in_cell = False
            self._cur_row.append(" ".join("".join(self._cur_cell).split()))
        elif tag == "tr" and self._in_row:
            self._in_row = False
            if self._cur_row:
                self._cur_table.append(self._cur_row)
        elif tag == "table" and self._table_depth > 0:
            self._table_depth -= 1
            if self._table_depth == 0 and self._cur_table:
                self.tables.append((self._cur_heading, self._cur_table))
                self._pre_text_buf = []

    def handle_data(self, data: str) -> None:
        if self._skip_depth > 0:
            return
        if self._in_cell:
            self._cur_cell.append(data)
        elif self._table_depth == 0:
            self._pre_text_buf.append(data)
            if len(self._pre_text_buf) > 40:
                self._pre_text_buf = self._pre_text_buf[-20:]


def parse_ths_eps_html(html_text: str) -> Optional[Dict[str, Any]]:
    """Parse consensus EPS forecast rows from THS ``worth.html`` (avoid Net Profit table)."""
    parser = _ThsTableParser()
    parser.feed(html_text)
    target_rows: Optional[List[List[str]]] = None
    fallback_rows: Optional[List[List[str]]] = None
    for heading, table in parser.tables:
        if len(table) < 2:
            continue
        header = [c.strip() for c in table[0]]
        if not ("年度" in header and "预测机构数" in header and "均值" in header):
            continue
        if "每股收益" in heading or "EPS" in heading.upper():
            target_rows = table
            break
        if "净利润" in heading:
            continue
        # THS places the EPS table first among the two identical-header summary tables.
        if fallback_rows is None:
            fallback_rows = table
    chosen = target_rows or fallback_rows
    if not chosen:
        return None
    header = chosen[0]
    col_idx = {name: idx for idx, name in enumerate(header)}
    forecasts: List[Dict[str, Any]] = []
    for row in chosen[1:]:
        if len(row) <= max(col_idx["年度"], col_idx["预测机构数"], col_idx["均值"]):
            continue
        year = str(row[col_idx["年度"]]).strip()
        if not re.fullmatch(r"20\d{2}", year):
            continue
        mean_eps = _safe_float(row[col_idx["均值"]])
        if mean_eps is None:
            continue
        forecasts.append(
            {
                "year": year,
                "org_count": _safe_int(row[col_idx["预测机构数"]]),
                "min_eps": _safe_float(row[col_idx["最小值"]]) if "最小值" in col_idx and len(row) > col_idx["最小值"] else None,
                "mean_eps": mean_eps,
                "max_eps": _safe_float(row[col_idx["最大值"]]) if "最大值" in col_idx and len(row) > col_idx["最大值"] else None,
                "industry_avg_eps": _safe_float(row[col_idx["行业平均数"]]) if "行业平均数" in col_idx and len(row) > col_idx["行业平均数"] else None,
            }
        )
    if not forecasts:
        return None
    return {
        "forecasts": forecasts[:3],
        "source": "ths_consensus",
    }


def fetch_ths_eps_forecast(stock_code: str, *, timeout: float = 10.0) -> Optional[Dict[str, Any]]:
    """Fetch THS institutional consensus EPS forecast from ``basic.10jqka.com.cn``."""
    norm = normalize_stock_code(stock_code)
    if len(norm) != 6 or not norm.isdigit() or _is_etf_code(norm):
        return None
    response = requests.get(
        _THS_WORTH_URL.format(code=norm),
        headers={
            "User-Agent": _DEFAULT_UA,
            "Referer": "https://basic.10jqka.com.cn/",
        },
        timeout=timeout,
    )
    response.raise_for_status()
    response.encoding = "gbk"
    return parse_ths_eps_html(response.text)
