"""Composite strategy orchestrator.

Runs the Universe → Trading → Risk pipeline for a single trading day,
producing a list of orders from the composite strategy's bound components.
"""

import json
import logging
from typing import Any, Dict, List, Optional

import pandas as pd

from app.domains.composite.market_constraints import Order

logger = logging.getLogger(__name__)


def _coerce_timestamp(value: Any, fallback: str) -> pd.Timestamp:
    if value is None:
        return pd.Timestamp(fallback)
    return pd.Timestamp(value)


def _normalize_ohlcv_row(symbol: str, raw_row: Dict[str, Any], trading_day: str) -> Dict[str, Any]:
    close_price = float(raw_row.get("close") or 0.0)
    open_price = float(raw_row.get("open") or close_price)
    high_price = float(raw_row.get("high") or max(open_price, close_price))
    low_price = float(raw_row.get("low") or min(open_price, close_price))
    volume = float(raw_row.get("volume") or 0.0)
    return {
        "instrument": symbol,
        "datetime": _coerce_timestamp(raw_row.get("datetime") or raw_row.get("date"), trading_day),
        "open": open_price,
        "high": high_price,
        "low": low_price,
        "close": close_price,
        "volume": volume,
    }


def _build_factor_frame(
    trading_day: str,
    symbols: List[str],
    market_data: Dict[str, Dict[str, float]],
    history_data: Optional[Dict[str, List[Dict[str, Any]]]],
) -> pd.DataFrame:
    rows: List[Dict[str, Any]] = []
    seen_keys: set[tuple[str, pd.Timestamp]] = set()

    for symbol in symbols:
        for raw_row in history_data.get(symbol, []) if history_data else []:
            row = _normalize_ohlcv_row(symbol, raw_row, trading_day)
            key = (symbol, row["datetime"])
            if key in seen_keys:
                continue
            seen_keys.add(key)
            rows.append(row)

        current_snapshot = market_data.get(symbol)
        if current_snapshot:
            current_row = _normalize_ohlcv_row(
                symbol,
                {**current_snapshot, "datetime": trading_day},
                trading_day,
            )
            current_key = (symbol, current_row["datetime"])
            if current_key not in seen_keys:
                rows.append(current_row)

    if not rows:
        return pd.DataFrame(columns=["open", "high", "low", "close", "volume"])

    frame = pd.DataFrame(rows)
    frame = frame.sort_values(["instrument", "datetime"])
    return frame.set_index(["instrument", "datetime"])[["open", "high", "low", "close", "volume"]]


def _compute_factor_scores(
    expression: str,
    trading_day: str,
    symbols: List[str],
    market_data: Dict[str, Dict[str, float]],
    history_data: Optional[Dict[str, List[Dict[str, Any]]]],
) -> pd.Series:
    if not expression or not symbols:
        return pd.Series(dtype=float)

    from app.domains.factors.expression_engine import (
        augment_factor_eval_ohlcv,
        compute_custom_factor,
        normalize_factor_expression,
    )

    # TASK-010: check factor cache before recomputing.
    from app.domains.composite.factor_cache import get_factor_cache

    cache = get_factor_cache()
    cache_key = cache.make_key(expression, symbols, trading_day, trading_day)
    cached = cache.get(cache_key)
    if cached is not None:
        return cached.reindex(symbols).dropna().astype(float)

    factor_frame = _build_factor_frame(trading_day, symbols, market_data, history_data)
    if factor_frame.empty:
        return pd.Series(dtype=float)

    eval_frame = augment_factor_eval_ohlcv(factor_frame)
    try:
        factor_values = compute_custom_factor(expression, eval_frame)
    except ValueError:
        normalized = normalize_factor_expression(expression)
        if normalized == expression:
            raise
        factor_values = compute_custom_factor(normalized, eval_frame)

    scores = factor_values.groupby(level=0).last().dropna()
    result = scores[scores.index.isin(symbols)].astype(float)

    # Persist to cache for reuse on subsequent days / runs.
    if not result.empty:
        cache.set(cache_key, result)

    return result


def _sort_symbols_by_factor(
    symbols: List[str],
    scores: pd.Series,
    direction: float,
) -> List[str]:
    if scores.empty:
        return symbols
    ranked = list(scores.sort_values(ascending=direction < 0).index)
    return [symbol for symbol in ranked if symbol in symbols]


def _config_int(config: Dict[str, Any], key: str, default: int) -> int:
    raw_value = config.get(key, default)
    try:
        return int(raw_value)
    except (TypeError, ValueError):
        return default


def _config_float(config: Dict[str, Any], key: str, default: float) -> float:
    raw_value = config.get(key, default)
    try:
        return float(raw_value)
    except (TypeError, ValueError):
        return default


class ComponentRunner:
    """Evaluates a single strategy component.

    Components can use ``config`` (declarative rules) or ``code`` (executable Python).
    This runner supports config-based evaluation; code-based execution is reserved
    for future expansion.
    """

    def __init__(self, component: Dict[str, Any], config_override: Optional[Dict] = None):
        self.component = component
        self.layer = component["layer"]
        self.sub_type = component.get("sub_type", "")
        self.name = component.get("name", "unknown")
        raw_config = component.get("config")
        if isinstance(raw_config, str):
            try:
                raw_config = json.loads(raw_config)
            except (json.JSONDecodeError, TypeError):
                raw_config = {}
        self.config: Dict[str, Any] = {**(raw_config or {}), **(config_override or {})}
        raw_params = component.get("parameters")
        if isinstance(raw_params, str):
            try:
                raw_params = json.loads(raw_params)
            except (json.JSONDecodeError, TypeError):
                raw_params = {}
        self.parameters: Dict[str, Any] = raw_params or {}


class UniverseRunner(ComponentRunner):
    """Selects tradable symbols from the full market."""

    def select(
        self,
        trading_day: str,
        all_symbols: List[str],
        market_data: Dict[str, Dict[str, float]],
        history_data: Optional[Dict[str, List[Dict[str, Any]]]] = None,
    ) -> List[str]:
        """Return a filtered list of symbols.

        Config-based filtering supports:
        - ``symbols``: explicit symbol list
        - ``top_n``: limit number of symbols (take first N from all_symbols)
        - ``min_volume``: minimum trading volume filter
        """
        symbols = self.config.get("symbols")
        if symbols and isinstance(symbols, list):
            return [s for s in symbols if s in all_symbols]

        result = list(all_symbols)

        min_volume = self.config.get("min_volume")
        if min_volume:
            result = [
                s for s in result
                if market_data.get(s, {}).get("volume", 0) >= min_volume
            ]

        factor_expression = str(self.config.get("factor_expression") or "").strip()
        if factor_expression and result:
            scores = _compute_factor_scores(
                factor_expression,
                trading_day,
                result,
                market_data,
                history_data,
            )
            result = _sort_symbols_by_factor(
                result,
                scores,
                _config_float(self.config, "direction", 1.0),
            )

        top_n = _config_int(self.config, "top_n", 0)
        if top_n > 0:
            result = result[:top_n]

        return result


class TradingRunner(ComponentRunner):
    """Generates trading signals for the selected universe."""

    def generate_signals(
        self,
        trading_day: str,
        universe: List[str],
        market_data: Dict[str, Dict[str, float]],
        positions: Dict[str, Any],
        history_data: Optional[Dict[str, List[Dict[str, Any]]]] = None,
    ) -> List[Dict[str, Any]]:
        """Return signal dicts: {symbol, direction, strength, reason}.

        Config-based signal generation supports:
        - ``hold_days``: sell after N days
        - ``buy_all``: buy all universe symbols not in position
        - ``max_daily_replacements``: cap the number of names replaced per day
        """
        signals: List[Dict[str, Any]] = []
        target_set: set[str] = set()
        capped_exits: Optional[set[str]] = None

        factor_expression = str(self.config.get("factor_expression") or "").strip()
        if factor_expression and universe:
            scores = _compute_factor_scores(
                factor_expression,
                trading_day,
                universe,
                market_data,
                history_data,
            )
            ranked_symbols = _sort_symbols_by_factor(
                universe,
                scores,
                _config_float(self.config, "direction", 1.0),
            )
            top_n = _config_int(
                self.config,
                "top_n",
                _config_int(self.config, "buy_top_n", len(ranked_symbols)),
            )
            target_symbols = ranked_symbols[:top_n] if top_n > 0 else ranked_symbols
            target_set = set(target_symbols)
            total_targets = max(len(target_symbols), 1)

            buy_symbols = [s for s in target_symbols if s not in positions]

            # Turnover control: a top-N factor portfolio re-ranks almost every
            # day and at A-share round-trip costs that churn eats the entire
            # gross alpha. When ``max_daily_replacements`` is configured, only
            # the worst-ranked dropouts are sold (up to the cap) and the same
            # number of best-ranked entrants is bought; the rest of the book
            # keeps running. Free slots (e.g. first entry or a flat book) are
            # always filled.
            max_replacements = _config_int(self.config, "max_daily_replacements", 0)
            if max_replacements > 0 and positions:
                rank_index = {s: i for i, s in enumerate(ranked_symbols)}
                exits = sorted(
                    (s for s in positions if s not in target_set),
                    key=lambda s: rank_index.get(s, len(ranked_symbols)),
                    reverse=True,
                )
                sells = exits[:max_replacements]
                entries = [s for s in target_symbols if s not in positions]
                free_slots = max(0, len(target_symbols) - (len(positions) - len(sells)))
                n_buys = min(len(entries), max(len(sells), min(free_slots, max_replacements)))
                buy_symbols = entries[:n_buys]
                capped_exits = set(sells)

            for symbol in buy_symbols:
                index = target_symbols.index(symbol) + 1
                signals.append(
                    {
                        "symbol": symbol,
                        "direction": "buy",
                        "strength": (total_targets - index + 1) / total_targets,
                        "reason": f"factor_rank({self.name})",
                    }
                )
        else:
            buy_all = self.config.get("buy_all", True)
            if buy_all:
                target_set = set(universe)
                for sym in universe:
                    if sym not in positions:
                        signals.append(
                            {
                                "symbol": sym,
                                "direction": "buy",
                                "strength": 1.0,
                                "reason": f"universe_select({self.name})",
                            }
                        )

            hold_days = self.config.get("hold_days")
            if hold_days and isinstance(hold_days, int):
                for sym, pos_info in positions.items():
                    if sym in universe:
                        held = pos_info.get("held_days", 0)
                        if held >= hold_days:
                            signals.append(
                                {
                                    "symbol": sym,
                                    "direction": "sell",
                                    "strength": 1.0,
                                    "reason": f"hold_days_exit({self.name}, {hold_days}d)",
                                }
                            )

        # Unified exit rule: positions that dropped out of the target set are
        # sold regardless of the signal mode (factor-ranked or buy_all). Without
        # this, buy_all deployments accumulate positions forever. With a
        # turnover cap only the capped exit list is sold; the rest is kept.
        if self.config.get("close_on_universe_exit", True):
            if capped_exits is not None:
                exit_symbols = [symbol for symbol in positions if symbol in capped_exits]
            else:
                exit_symbols = [symbol for symbol in positions if symbol not in target_set]
            for symbol in exit_symbols:
                signals.append(
                    {
                        "symbol": symbol,
                        "direction": "sell",
                        "strength": 1.0,
                        "reason": f"universe_exit({self.name})",
                    }
                )

        return signals


class RiskRunner(ComponentRunner):
    """Filters signals and produces sized orders."""

    def filter_and_size(
        self,
        signals: List[Dict[str, Any]],
        cash: float,
        positions: Dict[str, Any],
        prices: Dict[str, float],
    ) -> List[Order]:
        """Convert signals to sized orders after risk checks.

        Config-based risk rules:
        - ``max_position_pct``: max % of equity per position (default 0.1)
        - ``max_total_positions``: max number of concurrent positions
        - ``stop_loss_pct``: stop loss percentage
        """
        max_pos_pct = self.config.get("max_position_pct", 0.1)
        max_total = self.config.get("max_total_positions", 20)
        stop_loss_pct = self.config.get("stop_loss_pct")

        # Current portfolio value estimate
        portfolio_value = cash
        for sym, pos_info in positions.items():
            px = prices.get(sym, pos_info.get("avg_cost", 0))
            portfolio_value += px * pos_info.get("quantity", 0)

        # Budget tracking: buy orders must fit into the available cash.
        # Without this cap, orders sized off total portfolio value keep
        # exceeding the cash balance and get dropped on insufficient
        # funds, deadlocking the deployment (no buys, no sells, forever).
        remaining_cash = max(float(cash or 0.0), 0.0)
        current_count = len(positions)

        sell_orders: List[Order] = []
        buy_orders: List[Order] = []
        sold: set[str] = set()

        # Stop-loss sell signals first (they free cash and position slots).
        if stop_loss_pct:
            for sym, pos_info in positions.items():
                avg_cost = pos_info.get("avg_cost", 0)
                px = prices.get(sym, avg_cost)
                if avg_cost > 0 and px < avg_cost * (1 - stop_loss_pct):
                    quantity = pos_info.get("quantity", 0)
                    sell_orders.append(
                        Order(
                            symbol=sym,
                            direction="sell",
                            quantity=quantity,
                            price=px,
                            reason=f"stop_loss({self.name}, {stop_loss_pct:.0%})",
                        )
                    )
                    sold.add(sym)
                    current_count -= 1
                    # Credit proceeds net of execution slippage / fees; the
                    # backtest engine applies those at fill time.
                    remaining_cash += float(quantity or 0) * float(px or 0) * 0.997

        # Process sells before buys: the proceeds and freed slots from today's
        # exits fund today's entries. Sizing buys against pre-sale cash left a
        # chunk of the book permanently in cash (~44% idle in a 10-name book
        # where ~4 names rotate daily).
        buy_signals: List[Dict[str, Any]] = []
        for sig in signals:
            sym = sig["symbol"]
            direction = sig["direction"]
            px = prices.get(sym, 0)
            if direction == "sell":
                # Sells pass through even without a price (quantity comes from
                # the position) so the executor records a visible no-price
                # rejection instead of the order silently disappearing here.
                pos_info = positions.get(sym)
                if sym in sold or not pos_info:
                    continue
                quantity = pos_info.get("quantity", 0)
                if quantity <= 0:
                    continue
                sell_orders.append(
                    Order(
                        symbol=sym,
                        direction="sell",
                        quantity=quantity,
                        price=px,
                        reason=sig.get("reason", ""),
                    )
                )
                sold.add(sym)
                current_count -= 1
                remaining_cash += float(quantity) * float(px or 0) * 0.997
            elif direction == "buy":
                if px <= 0:
                    continue
                buy_signals.append(sig)

        for sig in buy_signals:
            sym = sig["symbol"]
            px = prices.get(sym, 0)
            if current_count >= max_total:
                continue  # max positions reached
            # Size: allocate max_pos_pct of portfolio, capped by the cash still
            # available so the order can actually fill. Sizing exactly to cash
            # leaves no headroom for the slippage/commission applied at fill
            # time, and the buy would be rejected for insufficient funds.
            alloc = min(portfolio_value * max_pos_pct, remaining_cash * 0.999)
            quantity = int(alloc / px) if px > 0 else 0
            if quantity > 0:
                buy_orders.append(
                    Order(
                        symbol=sym,
                        direction="buy",
                        quantity=quantity,
                        price=px,
                        reason=sig.get("reason", ""),
                    )
                )
                current_count += 1
                remaining_cash -= quantity * px

        return sell_orders + buy_orders


class CompositeStrategyOrchestrator:
    """Orchestrates the Universe → Trading → Risk pipeline.

    Takes bound components (resolved from bindings) and runs them in sequence
    for a single trading day.
    """

    def __init__(
        self,
        universe_components: List[Dict[str, Any]],
        trading_components: List[Dict[str, Any]],
        risk_components: List[Dict[str, Any]],
    ):
        self.universe_runners = [
            UniverseRunner(c, c.get("config_override"))
            for c in universe_components
        ]
        self.trading_runners = [
            TradingRunner(c, c.get("config_override"))
            for c in trading_components
        ]
        self.risk_runners = [
            RiskRunner(c, c.get("config_override"))
            for c in risk_components
        ]

    def run_day(
        self,
        trading_day: str,
        all_symbols: List[str],
        market_data: Dict[str, Dict[str, float]],
        prices: Dict[str, float],
        cash: float,
        positions: Dict[str, Any],
        history_data: Optional[Dict[str, List[Dict[str, Any]]]] = None,
    ) -> List[Order]:
        """Run the full pipeline for one trading day.

        Args:
            trading_day: ISO date string.
            all_symbols: Full list of available symbols.
            market_data: symbol → {close, volume, ...} for the day.
            prices: symbol → close price for the day.
            cash: Current cash balance.
            positions: symbol → {quantity, avg_cost, held_days, ...}.

        Returns:
            List of sized and risk-filtered orders.
        """
        # 1. Universe selection: merge results from all universe components
        universe: List[str] = []
        seen: set = set()
        for runner in self.universe_runners:
            selected = runner.select(
                trading_day,
                all_symbols,
                market_data,
                history_data,
            )
            for s in selected:
                if s not in seen:
                    universe.append(s)
                    seen.add(s)

        if not universe and not positions:
            return []

        # 2. Trading signal generation: merge signals with weight-based voting
        all_signals: List[Dict[str, Any]] = []
        for runner in self.trading_runners:
            signals = runner.generate_signals(
                trading_day,
                universe,
                market_data,
                positions,
                history_data,
            )
            weight = runner.config.get("weight", 1.0)
            for sig in signals:
                sig["strength"] = sig.get("strength", 1.0) * weight
            all_signals.extend(signals)

        # Deduplicate: if multiple signals for same symbol+direction, pick strongest
        signal_map: Dict[str, Dict[str, Any]] = {}
        for sig in all_signals:
            key = f"{sig['symbol']}_{sig['direction']}"
            existing = signal_map.get(key)
            if existing is None or sig["strength"] > existing["strength"]:
                signal_map[key] = sig
        merged_signals = list(signal_map.values())

        # 3. Risk filtering: chain through risk components sequentially
        orders: List[Order] = []
        if self.risk_runners:
            for runner in self.risk_runners:
                orders = runner.filter_and_size(
                    merged_signals, cash, positions, prices
                )
                # Convert remaining orders back to signals for next risk runner
                merged_signals = [
                    {
                        "symbol": o.symbol,
                        "direction": o.direction,
                        "strength": 1.0,
                        "reason": o.reason,
                    }
                    for o in orders
                ]
        else:
            # No risk components — do basic sizing with defaults
            default_risk = RiskRunner(
                {"layer": "risk", "sub_type": "default", "name": "default_risk"},
            )
            orders = default_risk.filter_and_size(
                merged_signals, cash, positions, prices
            )

        return orders
