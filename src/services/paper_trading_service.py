# -*- coding: utf-8 -*-
"""Local virtual paper-trading engine backed by PortfolioService.

Executes simulated A-share/ETF trades strictly inside the local SQLite ledger
(no external broker calls, no real orders) using ``DecisionSignal`` outputs
and realistic A-share rules: 100-share lots, T+1 sellability check, slippage,
minimum commission, and stock-only sell stamp duty.
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import os
from dataclasses import asdict, dataclass, field
from datetime import date, datetime, timezone
from typing import Any, Callable, Dict, List, Optional, Sequence
from zoneinfo import ZoneInfo

from data_provider.base import DataFetcherManager, _is_etf_code, normalize_stock_code
from src.services.decision_signal_service import DecisionSignalService
from src.services.portfolio_service import PortfolioConflictError, PortfolioService

logger = logging.getLogger(__name__)

_SHANGHAI = ZoneInfo("Asia/Shanghai")
_DEFAULT_BROKER = "paper"
_DEFAULT_ACCOUNT_NAME = "AI 模拟盘"
_DEFAULT_INITIAL_CASH = 100000.0
_DEFAULT_MAX_POS_PCT = 0.20
_DEFAULT_PROBE_POS_PCT = 0.10
_DEFAULT_MIN_WATCH_SCORE = 60
_DEFAULT_SLIPPAGE_BPS = 5.0
_DEFAULT_COMMISSION_RATE = 0.00025
_DEFAULT_MIN_COMMISSION = 5.0
_DEFAULT_STAMP_TAX_RATE = 0.0005
_FALLBACK_STOP_LOSS_PCT = 0.06
_LOT_SIZE = 100


@dataclass(frozen=True)
class PaperTradingConfig:
    """Runtime settings for the local virtual paper-trading ledger."""

    account_name: str = _DEFAULT_ACCOUNT_NAME
    broker: str = _DEFAULT_BROKER
    initial_cash: float = _DEFAULT_INITIAL_CASH
    max_position_pct: float = _DEFAULT_MAX_POS_PCT
    probe_position_pct: float = _DEFAULT_PROBE_POS_PCT
    min_watch_score: int = _DEFAULT_MIN_WATCH_SCORE
    slippage_bps: float = _DEFAULT_SLIPPAGE_BPS
    commission_rate: float = _DEFAULT_COMMISSION_RATE
    min_commission: float = _DEFAULT_MIN_COMMISSION
    stamp_tax_rate: float = _DEFAULT_STAMP_TAX_RATE

    @classmethod
    def from_env(cls) -> "PaperTradingConfig":
        def _env_float(key: str, default: float, minimum: float = 0.0) -> float:
            raw = os.getenv(key)
            if raw is None or not raw.strip():
                return default
            try:
                value = float(raw.strip())
            except ValueError:
                return default
            return max(minimum, value)

        def _env_int(key: str, default: int, minimum: int = 0) -> int:
            raw = os.getenv(key)
            if raw is None or not raw.strip():
                return default
            try:
                value = int(raw.strip())
            except ValueError:
                return default
            return max(minimum, value)

        max_pos = min(1.0, _env_float("PAPER_TRADING_MAX_POS_PCT", _DEFAULT_MAX_POS_PCT, 0.01))
        probe_pos = min(max_pos, _env_float("PAPER_TRADING_PROBE_POS_PCT", _DEFAULT_PROBE_POS_PCT, 0.01))
        return cls(
            account_name=(os.getenv("PAPER_TRADING_ACCOUNT_NAME") or _DEFAULT_ACCOUNT_NAME).strip()
            or _DEFAULT_ACCOUNT_NAME,
            initial_cash=_env_float("PAPER_TRADING_INITIAL_CASH", _DEFAULT_INITIAL_CASH, 1000.0),
            max_position_pct=max_pos,
            probe_position_pct=probe_pos,
            min_watch_score=_env_int("PAPER_TRADING_MIN_WATCH_SCORE", _DEFAULT_MIN_WATCH_SCORE, 0),
            slippage_bps=_env_float("PAPER_TRADING_SLIPPAGE_BPS", _DEFAULT_SLIPPAGE_BPS, 0.0),
            commission_rate=_env_float("PAPER_TRADING_COMMISSION_RATE", _DEFAULT_COMMISSION_RATE, 0.0),
            min_commission=_env_float("PAPER_TRADING_MIN_COMMISSION", _DEFAULT_MIN_COMMISSION, 0.0),
        )


@dataclass
class PlannedTrade:
    symbol: str
    side: str
    quantity: int
    ref_price: float
    exec_price: float
    fee: float
    tax: float
    reason_tag: str
    note: str
    trade_uid: str


@dataclass
class PaperTradingResult:
    account_id: int
    account_name: str
    as_of: str
    dry_run: bool
    skipped_reason: Optional[str] = None
    executed: List[Dict[str, Any]] = field(default_factory=list)
    planned: List[Dict[str, Any]] = field(default_factory=list)
    skipped_symbols: List[Dict[str, str]] = field(default_factory=list)
    total_cash: float = 0.0
    total_equity: float = 0.0
    position_count: int = 0


def _shanghai_today() -> date:
    return datetime.now(_SHANGHAI).date()


def _parse_optional_float(value: Any) -> Optional[float]:
    if value is None or isinstance(value, bool):
        return None
    try:
        parsed = float(value)
    except (TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) and parsed > 0 else None


def _parse_utc_to_shanghai_date(raw: Any) -> Optional[date]:
    if raw is None:
        return None
    if isinstance(raw, datetime):
        dt = raw if raw.tzinfo is not None else raw.replace(tzinfo=timezone.utc)
        return dt.astimezone(_SHANGHAI).date()
    text = str(raw).strip()
    if not text:
        return None
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        dt = datetime.fromisoformat(text)
    except ValueError:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(_SHANGHAI).date()


def _is_cn_equity_or_etf(symbol: str) -> bool:
    code = normalize_stock_code(symbol or "")
    return len(code) == 6 and code.isdigit()


def _calc_commission(amount: float, config: PaperTradingConfig) -> float:
    return round(max(config.min_commission, amount * config.commission_rate), 2)


def _calc_stamp_tax(symbol: str, side: str, amount: float, config: PaperTradingConfig) -> float:
    if side != "sell" or _is_etf_code(symbol):
        return 0.0
    return round(amount * config.stamp_tax_rate, 2)


def _round_lot(shares: float) -> int:
    if shares <= 0:
        return 0
    return (int(shares) // _LOT_SIZE) * _LOT_SIZE


class PaperTradingService:
    """Manage a local virtual A-share/ETF portfolio driven by DecisionSignals."""

    def __init__(
        self,
        *,
        config: Optional[PaperTradingConfig] = None,
        portfolio_service: Optional[PortfolioService] = None,
        signal_service: Optional[DecisionSignalService] = None,
        price_provider: Optional[Callable[[str], Optional[float]]] = None,
    ) -> None:
        self.config = config or PaperTradingConfig.from_env()
        self.portfolio_service = portfolio_service or PortfolioService()
        self.signal_service = signal_service or DecisionSignalService()
        self._price_provider = price_provider
        self._fetcher_manager: Optional[DataFetcherManager] = None

    def _find_existing_account(self) -> Optional[Dict[str, Any]]:
        """Read-only lookup for the active paper-trading account."""
        accounts = self.portfolio_service.list_accounts(include_inactive=False)
        existing = next(
            (
                acc
                for acc in accounts
                if (acc.get("broker") or "").strip().lower() == self.config.broker
                and (acc.get("name") or "").strip() == self.config.account_name
            ),
            None,
        )
        if existing is None:
            existing = next(
                (
                    acc
                    for acc in accounts
                    if (acc.get("broker") or "").strip().lower() == self.config.broker
                ),
                None,
            )
        return existing

    def ensure_account(self, as_of: Optional[date] = None) -> Dict[str, Any]:
        """Return the active paper-trading account, creating and funding it once."""
        event_date = as_of or _shanghai_today()
        existing = self._find_existing_account()
        if existing is None:
            existing = self.portfolio_service.create_account(
                name=self.config.account_name,
                broker=self.config.broker,
                market="cn",
                base_currency="CNY",
            )
            logger.info(
                "[PaperTrading] Created virtual account id=%s name=%s",
                existing.get("id"),
                existing.get("name"),
            )
        account_id = int(existing["id"])
        try:
            self.portfolio_service.record_cash_ledger(
                account_id=account_id,
                event_date=event_date,
                direction="in",
                amount=self.config.initial_cash,
                currency="CNY",
                source_uid=f"paper-init-{account_id}",
                note=f"模拟盘初始本金 {self.config.initial_cash:.0f} CNY",
            )
            logger.info(
                "[PaperTrading] Seeded initial cash %.2f CNY for account_id=%s",
                self.config.initial_cash,
                account_id,
            )
        except PortfolioConflictError:
            pass
        return existing

    def _resolve_price(
        self,
        symbol: str,
        signal: Optional[Dict[str, Any]],
        as_of: date,
    ) -> Optional[float]:
        if self._price_provider is not None:
            return _parse_optional_float(self._price_provider(symbol))
        try:
            if self._fetcher_manager is None:
                self._fetcher_manager = DataFetcherManager()
            quote = self._fetcher_manager.get_realtime_quote(symbol)
            price = _parse_optional_float(getattr(quote, "price", None) if quote else None)
            if price is not None:
                return price
        except Exception as exc:
            logger.warning("[PaperTrading] Quote lookup failed for %s: %s", symbol, exc)
        if isinstance(signal, dict):
            signal_date = _parse_utc_to_shanghai_date(signal.get("created_at"))
            if signal_date == as_of:
                evidence = signal.get("evidence")
                if isinstance(evidence, dict):
                    return _parse_optional_float(evidence.get("current_price"))
        return None

    def _load_bought_today_by_symbol(self, account_id: int, as_of: date) -> Dict[str, float]:
        bought: Dict[str, float] = {}
        page = 1
        while True:
            resp = self.portfolio_service.list_trade_events(
                account_id=account_id,
                date_from=as_of,
                date_to=as_of,
                side="buy",
                page=page,
                page_size=100,
            )
            items = resp.get("items") or []
            for item in items:
                if not isinstance(item, dict):
                    continue
                symbol = normalize_stock_code(str(item.get("symbol") or ""))
                qty = float(item.get("quantity") or 0.0)
                if symbol and qty > 0:
                    bought[symbol] = bought.get(symbol, 0.0) + qty
            total = int(resp.get("total") or 0)
            if not items or page * 100 >= total:
                break
            page += 1
        return bought

    def _build_sell_plan(
        self,
        *,
        account_id: int,
        as_of: date,
        symbol: str,
        pos: Dict[str, Any],
        bought_today: float,
        signal: Optional[Dict[str, Any]],
        ref_price: float,
    ) -> Optional[PlannedTrade]:
        total_qty = float(pos.get("quantity") or 0.0)
        if total_qty <= 0:
            return None
        sellable_qty = max(0.0, total_qty - bought_today)
        if sellable_qty <= 0:
            return None

        avg_cost = _parse_optional_float(pos.get("avg_cost"))
        action = str((signal or {}).get("action") or "").strip().lower()
        stop_loss = _parse_optional_float((signal or {}).get("stop_loss"))
        if stop_loss is None and avg_cost is not None:
            stop_loss = round(avg_cost * (1.0 - _FALLBACK_STOP_LOSS_PCT), 4)
        target_price = _parse_optional_float((signal or {}).get("target_price"))

        reason_tag = ""
        sell_qty = 0
        reason_desc = ""
        if stop_loss is not None and ref_price <= stop_loss:
            reason_tag = "stop_loss"
            sell_qty = int(sellable_qty)
            reason_desc = f"触发止损({ref_price:.3f}<={stop_loss:.3f})"
        elif target_price is not None and ref_price >= target_price:
            reason_tag = "take_profit"
            sell_qty = int(sellable_qty)
            reason_desc = f"触发止盈({ref_price:.3f}>={target_price:.3f})"
        elif action in ("sell", "avoid"):
            reason_tag = f"signal_{action}"
            sell_qty = int(sellable_qty)
            reason_desc = f"信号{action}全平"
        elif action == "reduce":
            reason_tag = "signal_reduce"
            half_lot = _round_lot(sellable_qty / 2.0)
            sell_qty = half_lot if half_lot >= _LOT_SIZE else int(sellable_qty)
            reason_desc = "信号reduce减半"
        else:
            return None

        if sell_qty <= 0:
            return None
        exec_price = round(ref_price * (1.0 - self.config.slippage_bps / 10000.0), 4)
        gross = exec_price * sell_qty
        fee = _calc_commission(gross, self.config)
        tax = _calc_stamp_tax(symbol, "sell", gross, self.config)
        return PlannedTrade(
            symbol=symbol,
            side="sell",
            quantity=sell_qty,
            ref_price=ref_price,
            exec_price=exec_price,
            fee=fee,
            tax=tax,
            reason_tag=reason_tag,
            note=f"[模拟盘] {reason_desc}",
            trade_uid=f"paper:{account_id}:{as_of.isoformat()}:{symbol}:sell:{reason_tag}",
        )

    def _build_buy_plan(
        self,
        *,
        account_id: int,
        as_of: date,
        symbol: str,
        held_qty: float,
        held_mv: float,
        total_equity: float,
        available_cash: float,
        signal: Optional[Dict[str, Any]],
        ref_price: float,
    ) -> Optional[PlannedTrade]:
        if not isinstance(signal, dict) or total_equity <= 0 or available_cash <= 0:
            return None
        action = str(signal.get("action") or "").strip().lower()
        score = signal.get("score")
        score_val = int(score) if isinstance(score, (int, float)) and not isinstance(score, bool) else None
        entry_high = _parse_optional_float(signal.get("entry_high"))
        stop_loss = _parse_optional_float(signal.get("stop_loss"))
        target_price = _parse_optional_float(signal.get("target_price"))

        target_pct = 0.0
        reason_tag = ""
        reason_desc = ""
        if action in ("buy", "add"):
            target_pct = self.config.max_position_pct
            reason_tag = f"signal_{action}"
            reason_desc = f"信号{action}至目标仓位{int(target_pct * 100)}%"
        elif held_qty <= 0 and (
            action == "hold"
            or (action == "watch" and score_val is not None and score_val >= self.config.min_watch_score)
        ):
            # Discipline guard for conservative profiles: only probe when risk/reward bounds exist and price is not chased.
            if stop_loss is None or target_price is None or not (stop_loss < ref_price < target_price):
                return None
            if entry_high is not None and ref_price > entry_high:
                return None
            target_pct = self.config.probe_position_pct
            reason_tag = "probe_hold" if action == "hold" else "probe_watch"
            reason_desc = (
                f"偏多试探({action}/score={score_val if score_val is not None else 'N/A'}) "
                f"目标{int(target_pct * 100)}% 止损{stop_loss:.3f} 目标{target_price:.3f}"
            )
        else:
            return None

        target_value = total_equity * target_pct
        add_value = target_value - held_mv
        if add_value <= 0:
            return None

        exec_price = round(ref_price * (1.0 + self.config.slippage_bps / 10000.0), 4)
        # Leave room for minimum/rate commission before rounding to 100-share lots.
        budget = min(add_value, available_cash)
        max_qty = _round_lot(budget / exec_price)
        while max_qty >= _LOT_SIZE:
            gross = exec_price * max_qty
            fee = _calc_commission(gross, self.config)
            if gross + fee <= available_cash:
                break
            max_qty -= _LOT_SIZE
        if max_qty < _LOT_SIZE:
            return None

        gross = exec_price * max_qty
        fee = _calc_commission(gross, self.config)
        return PlannedTrade(
            symbol=symbol,
            side="buy",
            quantity=max_qty,
            ref_price=ref_price,
            exec_price=exec_price,
            fee=fee,
            tax=0.0,
            reason_tag=reason_tag,
            note=f"[模拟盘] {reason_desc}",
            trade_uid=f"paper:{account_id}:{as_of.isoformat()}:{symbol}:buy:{reason_tag}",
        )

    @staticmethod
    def _is_cn_trading_day(target_date: date) -> bool:
        if target_date.weekday() >= 5:
            return False
        try:
            from src.core.trading_calendar import is_market_open

            return bool(is_market_open("cn", target_date))
        except Exception:
            return True

    def run_daily(
        self,
        *,
        stock_codes: Optional[Sequence[str]] = None,
        as_of: Optional[date] = None,
        dry_run: bool = False,
        allow_weekend: bool = False,
    ) -> PaperTradingResult:
        """Evaluate active signals for CN watchlist/holdings and record simulated trades."""
        as_of_date = as_of or _shanghai_today()
        if dry_run:
            account = self._find_existing_account()
            account_id = int(account["id"]) if account is not None else 0
            account_name = str((account or {}).get("name") or self.config.account_name)
        else:
            account = self.ensure_account(as_of=as_of_date)
            account_id = int(account["id"])
            account_name = str(account.get("name") or self.config.account_name)
        result = PaperTradingResult(
            account_id=account_id,
            account_name=account_name,
            as_of=as_of_date.isoformat(),
            dry_run=dry_run,
        )

        if not allow_weekend and not self._is_cn_trading_day(as_of_date):
            result.skipped_reason = "weekend" if as_of_date.weekday() >= 5 else "market_closed"
            return result

        if account is not None:
            snapshot_before = self.portfolio_service.get_portfolio_snapshot(
                account_id=account_id,
                as_of=as_of_date,
                include_realtime=True,
                read_only=dry_run,
            )
            account_state = (snapshot_before.get("accounts") or [{}])[0]
            available_cash = float(account_state.get("total_cash") or 0.0)
            total_equity = float(account_state.get("total_equity") or available_cash)
            raw_positions = account_state.get("positions") or []
        else:
            # Pure in-memory simulation for dry-run before the account exists in SQLite.
            available_cash = float(self.config.initial_cash)
            total_equity = available_cash
            raw_positions = []
        positions_by_symbol: Dict[str, Dict[str, Any]] = {}
        for pos in raw_positions:
            if isinstance(pos, dict) and pos.get("symbol"):
                norm = normalize_stock_code(str(pos["symbol"]))
                if float(pos.get("quantity") or 0.0) > 0:
                    positions_by_symbol[norm] = pos

        if stock_codes is None:
            from src.config import get_config

            stock_codes = list(getattr(get_config(), "stock_list", None) or [])

        universe: List[str] = []
        seen = set()
        for raw_code in list(positions_by_symbol.keys()) + list(stock_codes):
            norm = normalize_stock_code(str(raw_code or ""))
            if not norm or norm in seen or not _is_cn_equity_or_etf(norm):
                continue
            seen.add(norm)
            universe.append(norm)

        if self._price_provider is None and universe:
            try:
                if self._fetcher_manager is None:
                    self._fetcher_manager = DataFetcherManager()
                self._fetcher_manager.prefetch_realtime_quotes(universe)
            except Exception as exc:
                logger.debug("[PaperTrading] Realtime prefetch skipped: %s", exc)

        signals_by_symbol: Dict[str, Optional[Dict[str, Any]]] = {}
        prices_by_symbol: Dict[str, float] = {}
        for symbol in universe:
            try:
                resp = self.signal_service.get_latest_active(stock_code=symbol, market="cn", limit=1)
                items = resp.get("items") or []
                signal = items[0] if items else None
            except Exception as exc:
                logger.warning("[PaperTrading] Failed to load signal for %s: %s", symbol, exc)
                signal = None
            signals_by_symbol[symbol] = signal

            price = self._resolve_price(symbol, signal, as_of_date)
            if price is None:
                result.skipped_symbols.append({"symbol": symbol, "reason": "no_price"})
                continue
            prices_by_symbol[symbol] = price

        # Backfill equity if a held position had no snapshot price yet but resolved one above.
        for symbol, pos in positions_by_symbol.items():
            if not pos.get("price_available") and symbol in prices_by_symbol:
                total_equity += float(pos.get("quantity") or 0.0) * prices_by_symbol[symbol]

        bought_today_map = (
            self._load_bought_today_by_symbol(account_id, as_of_date)
            if account is not None
            else {}
        )
        planned_sells: List[PlannedTrade] = []
        planned_buys: List[PlannedTrade] = []

        # Execute sells first so proceeds become available and risk exits run before entries.
        for symbol, pos in positions_by_symbol.items():
            ref_price = prices_by_symbol.get(symbol)
            if ref_price is None:
                continue
            sell_plan = self._build_sell_plan(
                account_id=account_id,
                as_of=as_of_date,
                symbol=symbol,
                pos=pos,
                bought_today=bought_today_map.get(symbol, 0.0),
                signal=signals_by_symbol.get(symbol),
                ref_price=ref_price,
            )
            if sell_plan is not None:
                planned_sells.append(sell_plan)

        projected_cash = available_cash
        sold_symbols = set()
        for plan in planned_sells:
            result.planned.append(asdict(plan))
            if dry_run:
                projected_cash += plan.exec_price * plan.quantity - plan.fee - plan.tax
                sold_symbols.add(plan.symbol)
                continue
            try:
                self.portfolio_service.record_trade(
                    account_id=account_id,
                    symbol=plan.symbol,
                    trade_date=as_of_date,
                    side="sell",
                    quantity=plan.quantity,
                    price=plan.exec_price,
                    fee=plan.fee,
                    tax=plan.tax,
                    market="cn",
                    currency="CNY",
                    trade_uid=plan.trade_uid,
                    note=plan.note,
                )
                projected_cash += plan.exec_price * plan.quantity - plan.fee - plan.tax
                sold_symbols.add(plan.symbol)
                result.executed.append(asdict(plan))
            except PortfolioConflictError:
                logger.info("[PaperTrading] Duplicate sell skipped: %s", plan.trade_uid)
            except Exception as exc:
                logger.warning("[PaperTrading] Sell failed for %s: %s", plan.symbol, exc)
                result.skipped_symbols.append({"symbol": plan.symbol, "reason": f"sell_error:{type(exc).__name__}"})

        for symbol in universe:
            if symbol in sold_symbols:
                continue
            if bought_today_map.get(symbol, 0.0) > 0:
                continue
            ref_price = prices_by_symbol.get(symbol)
            if ref_price is None:
                continue
            pos = positions_by_symbol.get(symbol) or {}
            held_qty = float(pos.get("quantity") or 0.0)
            held_mv = held_qty * ref_price
            buy_plan = self._build_buy_plan(
                account_id=account_id,
                as_of=as_of_date,
                symbol=symbol,
                held_qty=held_qty,
                held_mv=held_mv,
                total_equity=total_equity,
                available_cash=projected_cash,
                signal=signals_by_symbol.get(symbol),
                ref_price=ref_price,
            )
            if buy_plan is None:
                continue
            result.planned.append(asdict(buy_plan))
            if dry_run:
                projected_cash -= buy_plan.exec_price * buy_plan.quantity + buy_plan.fee
                continue
            try:
                self.portfolio_service.record_trade(
                    account_id=account_id,
                    symbol=buy_plan.symbol,
                    trade_date=as_of_date,
                    side="buy",
                    quantity=buy_plan.quantity,
                    price=buy_plan.exec_price,
                    fee=buy_plan.fee,
                    tax=0.0,
                    market="cn",
                    currency="CNY",
                    trade_uid=buy_plan.trade_uid,
                    note=buy_plan.note,
                )
                projected_cash -= buy_plan.exec_price * buy_plan.quantity + buy_plan.fee
                result.executed.append(asdict(buy_plan))
            except PortfolioConflictError:
                logger.info("[PaperTrading] Duplicate buy skipped: %s", buy_plan.trade_uid)
            except Exception as exc:
                logger.warning("[PaperTrading] Buy failed for %s: %s", buy_plan.symbol, exc)
                result.skipped_symbols.append({"symbol": buy_plan.symbol, "reason": f"buy_error:{type(exc).__name__}"})

        if account is not None:
            snapshot_after = self.portfolio_service.get_portfolio_snapshot(
                account_id=account_id,
                as_of=as_of_date,
                include_realtime=True,
                read_only=dry_run,
            )
            final_state = (snapshot_after.get("accounts") or [{}])[0]
            result.total_cash = float(final_state.get("total_cash") or 0.0)
            result.total_equity = float(final_state.get("total_equity") or 0.0)
            result.position_count = len(final_state.get("positions") or [])
        else:
            planned_buy_mv = sum(
                float(t["ref_price"]) * int(t["quantity"])
                for t in result.planned
                if t["side"] == "buy"
            )
            result.total_cash = round(projected_cash, 2)
            result.total_equity = round(projected_cash + planned_buy_mv, 2)
            result.position_count = sum(1 for t in result.planned if t["side"] == "buy")
        logger.info(
            "[PaperTrading] account_id=%s as_of=%s dry_run=%s planned=%d executed=%d cash=%.2f equity=%.2f positions=%d",
            result.account_id,
            result.as_of,
            dry_run,
            len(result.planned),
            len(result.executed),
            result.total_cash,
            result.total_equity,
            result.position_count,
        )
        return result


def run_daily_paper_trading(
    *,
    as_of: Optional[date] = None,
    dry_run: bool = False,
    allow_weekend: bool = False,
) -> PaperTradingResult:
    """Convenience entry point for scheduler hooks and CLI invocations."""
    return PaperTradingService().run_daily(
        as_of=as_of,
        dry_run=dry_run,
        allow_weekend=allow_weekend,
    )


def _main() -> int:
    parser = argparse.ArgumentParser(description="Run local virtual paper-trading ledger")
    parser.add_argument("--init-only", action="store_true", help="Create and seed account only")
    parser.add_argument("--dry-run", action="store_true", help="Plan trades without writing to SQLite")
    parser.add_argument("--as-of", type=str, default=None, help="Override trading date (YYYY-MM-DD)")
    parser.add_argument("--allow-weekend", action="store_true", help="Allow running on Sat/Sun")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s")
    target_date = date.fromisoformat(args.as_of) if args.as_of else None
    service = PaperTradingService()
    if args.init_only:
        account = service.ensure_account(as_of=target_date)
        snap = service.portfolio_service.get_portfolio_snapshot(
            account_id=int(account["id"]),
            as_of=target_date or _shanghai_today(),
            include_realtime=False,
            read_only=False,
        )
        account_state = (snap.get("accounts") or [{}])[0]
        print(json.dumps({"account": account, "equity": account_state.get("total_equity"), "cash": account_state.get("total_cash")}, ensure_ascii=False))
        return 0
    res = service.run_daily(
        as_of=target_date,
        dry_run=args.dry_run,
        allow_weekend=args.allow_weekend,
    )
    print(json.dumps(asdict(res), ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(_main())
