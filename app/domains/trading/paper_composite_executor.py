"""Paper composite executor.

Runs composite strategies against the paper account runtime by polling snapshot
quotes, invoking the composite orchestrator, and converting generated orders
into paper fills or signals.
"""

from __future__ import annotations

import json
import logging
import threading
from datetime import date, timedelta
from typing import Any, Dict, List, Optional

from sqlalchemy import text

from app.domains.composite.dao.composite_strategy_dao import CompositeStrategyDao
from app.domains.composite.dao.strategy_component_dao import StrategyComponentDao
from app.domains.composite.market_constraints import MarketConstraints, Order
from app.domains.composite.orchestrator import CompositeStrategyOrchestrator
from app.domains.market.service import MarketService
from app.domains.market.realtime_quote_service import RealtimeQuoteService
from app.domains.trading.dao.order_dao import OrderDao
from app.domains.trading.paper_execution_ledger import PaperExecutionLedger
from app.domains.trading.paper_gateway import PaperGatewayOrderRequest
from app.domains.trading.paper_strategy_executor import (
    _POLL_INTERVAL,
    _build_runtime_checkpoint,
    _normalize_vt_symbols,
    _throttled_warning,
)
from app.domains.trading.paper_account_service import PaperAccountService
from app.infrastructure.db.connections import connection

logger = logging.getLogger(__name__)

# SPEC-V2-012: a single bad tick / missing quote must not kill a live
# deployment. Iteration failures are retried; only this many consecutive
# failures (~15 min at the 30s poll interval) halt the deployment.
_MAX_CONSECUTIVE_LOOP_FAILURES = 30


def _parse_json(value: Any) -> Dict[str, Any]:
    if isinstance(value, dict):
        return dict(value)
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
            return parsed if isinstance(parsed, dict) else {}
        except (TypeError, json.JSONDecodeError):
            return {}
    return {}


def _symbol_code(symbol: str) -> str:
    return symbol.split(".", 1)[0].strip() if symbol else ""


def _prioritize_sells(orders: List[Order]) -> List[Order]:
    """Return orders with sells first (stable) so freed cash funds the buys."""
    return sorted(orders, key=lambda o: o.direction != "sell")


class PaperCompositeExecutor:
    """Manages running composite-strategy paper threads."""

    _instance: Optional["PaperCompositeExecutor"] = None
    _lock = threading.Lock()

    def __new__(cls) -> "PaperCompositeExecutor":
        with cls._lock:
            if cls._instance is None:
                cls._instance = super().__new__(cls)
                cls._instance._initialized = False
            return cls._instance

    def __init__(self) -> None:
        if self._initialized:
            return
        self._initialized = True
        self._threads: Dict[int, threading.Thread] = {}
        self._stop_events: Dict[int, threading.Event] = {}
        self._gateways: Dict[int, Any] = {}

    def start_deployment(
        self,
        deployment_id: int,
        paper_account_id: int,
        user_id: int,
        composite_strategy_id: int,
        strategy_name: str,
        vt_symbol: str,
        parameters: Dict[str, Any],
        execution_mode: str = "auto",
        gateway: Any = None,
    ) -> Dict[str, Any]:
        if deployment_id in self._threads and self._threads[deployment_id].is_alive():
            return {"success": False, "error": "Deployment already running"}

        stop_event = threading.Event()
        self._stop_events[deployment_id] = stop_event
        thread = threading.Thread(
            target=self._run_strategy,
            args=(
                deployment_id,
                paper_account_id,
                user_id,
                composite_strategy_id,
                strategy_name,
                vt_symbol,
                parameters,
                execution_mode,
                stop_event,
                gateway,
            ),
            daemon=True,
            name=f"paper-composite-{deployment_id}",
        )
        self._threads[deployment_id] = thread
        if gateway is not None:
            self._gateways[deployment_id] = gateway
        thread.start()
        return {"success": True, "deployment_id": deployment_id}

    def stop_deployment(self, deployment_id: int) -> bool:
        event = self._stop_events.get(deployment_id)
        if not event:
            return False
        event.set()
        return True

    def is_running(self, deployment_id: int) -> bool:
        thread = self._threads.get(deployment_id)
        return thread is not None and thread.is_alive()

    def _run_strategy(
        self,
        deployment_id: int,
        paper_account_id: int,
        user_id: int,
        composite_strategy_id: int,
        strategy_name: str,
        vt_symbol: str,
        parameters: Dict[str, Any],
        execution_mode: str,
        stop_event: threading.Event,
        gateway: Any,
    ) -> None:
        emitted_signal_keys: set[str] = set()
        rejected_order_keys: set[str] = set()
        current_day = date.today()
        history_cache: Dict[str, Dict[str, Any]] = {}
        crash_error = ""
        try:
            strategy, universe_components, trading_components, risk_components = self._load_composite_definition(
                user_id=user_id,
                composite_strategy_id=composite_strategy_id,
            )
            constraints = MarketConstraints.from_dict(_parse_json(strategy.get("market_constraints")))
            orchestrator = CompositeStrategyOrchestrator(
                universe_components,
                trading_components,
                risk_components,
            )

            vt_symbols = _normalize_vt_symbols(vt_symbol)
            vt_symbol_map = {_symbol_code(item): item for item in vt_symbols if _symbol_code(item)}
            all_symbols = list(dict.fromkeys(vt_symbols))
            if not all_symbols:
                raise ValueError("Composite paper deployment requires at least one symbol")

            quote_svc = RealtimeQuoteService()
            market_svc = MarketService()
            acct_svc = PaperAccountService()
            factor_lookback_days = self._resolve_factor_lookback_days(
                universe_components,
                trading_components,
            )

            consecutive_failures = 0
            while not stop_event.is_set():
                today = date.today()
                if today != current_day:
                    emitted_signal_keys.clear()
                    rejected_order_keys.clear()
                    current_day = today
                    history_cache.clear()

                try:
                    account = acct_svc.get_account(paper_account_id, user_id)
                    if not account:
                        raise ValueError("Paper account not found")

                    positions, buy_dates = self._load_positions(user_id=user_id, paper_account_id=paper_account_id)
                    market = account.get("market", "CN")

                    active_symbols = list(dict.fromkeys([*all_symbols, *positions.keys()]))
                    day_data: Dict[str, Dict[str, float]] = {}
                    prices: Dict[str, float] = {}
                    prev_close: Dict[str, float] = {}
                    priced_symbols: list[str] = []
                    missing_symbols: list[str] = []

                    for symbol in active_symbols:
                        # SPEC-V2-012: one symbol with a missing quote must not
                        # crash the whole deployment (e.g. a single stock with
                        # no realtime tick). Skip the symbol for this cycle.
                        try:
                            quote = quote_svc.get_quote(symbol, market)
                        except Exception:
                            missing_symbols.append(symbol)
                            _throttled_warning(
                                deployment_id,
                                "[paper-composite] quote fetch failed for %s; skipping this cycle",
                                symbol,
                            )
                            continue

                        if not isinstance(quote, dict):
                            missing_symbols.append(symbol)
                            continue

                        vt_value = vt_symbol_map.get(symbol, symbol)
                        if gateway is not None:
                            try:
                                gateway.publish_tick(vt_value, quote)
                            except Exception:
                                logger.debug("[paper-composite] publish_tick failed for %s", symbol, exc_info=True)

                        last_price = float(quote.get("last_price") or quote.get("price") or quote.get("current") or 0)
                        if last_price <= 0:
                            missing_symbols.append(symbol)
                            _throttled_warning(
                                deployment_id,
                                "[paper-composite] no valid price for %s; skipping this cycle",
                                symbol,
                            )
                            continue

                        previous_close = float(quote.get("prev_close") or quote.get("pre_close") or last_price or 0)
                        volume = float(quote.get("volume") or 0)
                        day_data[symbol] = {
                            "close": last_price,
                            "prev_close": previous_close,
                            "volume": volume,
                        }
                        prices[symbol] = last_price
                        prev_close[symbol] = previous_close
                        priced_symbols.append(symbol)

                    if not priced_symbols:
                        raise RuntimeError("no quotes available for any active symbol")

                    history_data = self._build_history_data(
                        active_symbols=priced_symbols,
                        vt_symbol_map=vt_symbol_map,
                        day_data=day_data,
                        today=today,
                        lookback_days=factor_lookback_days,
                        market_service=market_svc,
                        history_cache=history_cache,
                    )

                    orders = orchestrator.run_day(
                        trading_day=today.isoformat(),
                        all_symbols=priced_symbols,
                        market_data=day_data,
                        prices=prices,
                        cash=float(account.get("balance") or 0),
                        positions={s: p for s, p in positions.items() if s in prices},
                        history_data=history_data,
                    )

                    orders = constraints.apply_t_plus_n(orders, buy_dates, today)
                    orders = constraints.apply_price_limits(orders, prev_close, prices)
                    orders = constraints.apply_lot_size(orders)
                    # Execute sells before buys: freed cash funds the buys in the
                    # same pass (fund freeze is checked against live balance).
                    orders = _prioritize_sells(orders)

                    for order in orders:
                        order_key = f"{today.isoformat()}:{order.symbol}:{order.direction}:{order.quantity}:{order.reason}"
                        if execution_mode == "semi_auto" and order_key in emitted_signal_keys:
                            continue

                        if execution_mode == "semi_auto":
                            self._write_signal(
                                user_id=user_id,
                                paper_account_id=paper_account_id,
                                deployment_id=deployment_id,
                                order=order,
                                reason=f"Composite signal: {strategy_name}; {order.reason}".strip("; "),
                            )
                            emitted_signal_keys.add(order_key)
                            continue

                        self._execute_order(
                            deployment_id=deployment_id,
                            paper_account_id=paper_account_id,
                            user_id=user_id,
                            composite_strategy_id=composite_strategy_id,
                            strategy_name=strategy_name,
                            order=order,
                            constraints=constraints,
                            gateway=gateway,
                            vt_symbol=vt_symbol_map.get(order.symbol, order.symbol),
                            rejected_keys=rejected_order_keys,
                        )

                    PaperExecutionLedger().write_checkpoint(
                        deployment_id=deployment_id,
                        runtime_mode="composite_strategy_bridge",
                        strategy_kind="portfolio",
                        checkpoint=_build_runtime_checkpoint(
                            deployment_id=deployment_id,
                            vt_symbols=[vt_symbol_map.get(symbol, symbol) for symbol in active_symbols],
                            gateway=gateway,
                        ),
                    )
                    consecutive_failures = 0
                except Exception as exc:
                    # Transient failures (missing quotes, DB hiccups) are retried;
                    # only a sustained streak halts the deployment (SPEC-V2-012).
                    consecutive_failures += 1
                    logger.warning(
                        "[paper-composite] deployment %d iteration failed (%d/%d): %s",
                        deployment_id,
                        consecutive_failures,
                        _MAX_CONSECUTIVE_LOOP_FAILURES,
                        exc,
                    )
                    if consecutive_failures >= _MAX_CONSECUTIVE_LOOP_FAILURES:
                        logger.exception(
                            "[paper-composite] Deployment %d crashed after %d consecutive failures",
                            deployment_id,
                            consecutive_failures,
                        )
                        crash_error = str(exc)
                        break

                stop_event.wait(_POLL_INTERVAL)
        except Exception as exc:
            logger.exception("[paper-composite] Deployment %d crashed", deployment_id)
            crash_error = str(exc)
        finally:
            self._threads.pop(deployment_id, None)
            self._stop_events.pop(deployment_id, None)
            self._gateways.pop(deployment_id, None)
            try:
                with connection("quantmate") as conn:
                    if stop_event.is_set():
                        # Normal stop: runtime daemon already set desired_status.
                        conn.execute(
                            text("UPDATE paper_deployments SET status='stopped', stopped_at=NOW() WHERE id=:did AND status='running'"),
                            {"did": deployment_id},
                        )
                    else:
                        # Crash (SPEC-OPS-008): also clear desired_status so the
                        # runtime daemon does not restart us into a crash-loop.
                        # The next autopilot deploy (supersede) or a manual
                        # re-enable restarts trading deliberately.
                        conn.execute(
                            text(
                                "UPDATE paper_deployments SET status='stopped', desired_status='stopped', "
                                "runtime_status='error', runtime_error=:err, stopped_at=NOW() "
                                "WHERE id=:did AND status='running'"
                            ),
                            {"did": deployment_id, "err": crash_error[:500]},
                        )
                    conn.commit()
            except Exception:
                logger.debug("[paper-composite] failed to update stop status", exc_info=True)

            if not stop_event.is_set():
                try:
                    from app.domains.autopilot.alerts import emit_autopilot_alert

                    emit_autopilot_alert(
                        f"paper deployment {deployment_id} crashed and was halted "
                        f"(no auto-restart): {crash_error[:200]}"
                    )
                except Exception:
                    logger.debug("[paper-composite] failed to emit crash alert", exc_info=True)

    @staticmethod
    def _load_composite_definition(*, user_id: int, composite_strategy_id: int) -> tuple[dict[str, Any], list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
        composite_dao = CompositeStrategyDao()
        component_dao = StrategyComponentDao()

        strategy = composite_dao.get_for_user(composite_strategy_id, user_id)
        if not strategy:
            raise ValueError(f"Composite strategy {composite_strategy_id} not found")

        bindings = composite_dao.get_bindings(composite_strategy_id)
        if not bindings:
            raise ValueError("No component bindings defined")

        component_ids = {binding["component_id"] for binding in bindings}
        components_map = {
            component_id: component_dao.get_for_user(component_id, user_id)
            for component_id in component_ids
        }

        universe_components: list[dict[str, Any]] = []
        trading_components: list[dict[str, Any]] = []
        risk_components: list[dict[str, Any]] = []

        for binding in sorted(bindings, key=lambda item: item.get("ordinal", 0)):
            component = components_map.get(binding["component_id"])
            if not component:
                continue

            enriched = dict(component)
            enriched["config_override"] = _parse_json(binding.get("config_override"))
            enriched["weight"] = float(binding.get("weight", 1.0))

            layer = binding.get("layer", component.get("layer", ""))
            if layer == "universe":
                universe_components.append(enriched)
            elif layer == "trading":
                trading_components.append(enriched)
            elif layer == "risk":
                risk_components.append(enriched)

        if not trading_components:
            raise ValueError("At least one trading component is required")

        return strategy, universe_components, trading_components, risk_components

    @staticmethod
    def _load_positions(*, user_id: int, paper_account_id: int) -> tuple[Dict[str, Dict[str, Any]], Dict[str, date]]:
        ledger = PaperExecutionLedger()
        raw_positions = ledger.get_positions(user_id=user_id, paper_account_id=paper_account_id)
        buy_dates = PaperCompositeExecutor._load_buy_dates(paper_account_id=paper_account_id)

        positions: Dict[str, Dict[str, Any]] = {}
        today = date.today()
        for position in raw_positions:
            symbol = str(position.get("symbol") or "").strip()
            if not symbol:
                continue

            opened_on = buy_dates.get(symbol)
            held_days = (today - opened_on).days if opened_on else 0
            positions[symbol] = {
                "quantity": int(position.get("quantity") or 0),
                "avg_cost": float(position.get("avg_cost") or 0),
                "held_days": held_days,
            }

        return positions, buy_dates

    @staticmethod
    def _load_buy_dates(*, paper_account_id: int) -> Dict[str, date]:
        with connection("quantmate") as conn:
            rows = conn.execute(
                text(
                    """
                    SELECT symbol, MIN(opened_at) AS opened_at
                    FROM paper_position_lots
                    WHERE paper_account_id = :aid AND status = 'open' AND side = 'long'
                    GROUP BY symbol
                    """
                ),
                {"aid": paper_account_id},
            ).fetchall()

        return {
            str(row.symbol).strip(): row.opened_at.date() if hasattr(row.opened_at, "date") else row.opened_at
            for row in rows
            if getattr(row, "symbol", None) and getattr(row, "opened_at", None)
        }

    @staticmethod
    def _resolve_factor_lookback_days(*component_groups: list[dict[str, Any]]) -> int:
        lookback_days = 60
        for components in component_groups:
            for component in components:
                config = _parse_json(component.get("config"))
                config.update(component.get("config_override") or {})
                if not config.get("factor_expression"):
                    continue
                try:
                    lookback_days = max(lookback_days, int(config.get("factor_lookback_days") or 60))
                except (TypeError, ValueError):
                    continue
        return lookback_days

    @staticmethod
    def _build_history_data(
        *,
        active_symbols: list[str],
        vt_symbol_map: Dict[str, str],
        day_data: Dict[str, Dict[str, float]],
        today: date,
        lookback_days: int,
        market_service: MarketService,
        history_cache: Dict[str, Dict[str, Any]],
    ) -> Dict[str, list[Dict[str, Any]]]:
        history_data: Dict[str, list[Dict[str, Any]]] = {}
        start_date = today - timedelta(days=max(lookback_days * 3, 90))
        today_str = today.isoformat()

        for symbol in active_symbols:
            cache_entry = history_cache.get(symbol)
            if cache_entry and cache_entry.get("as_of") == today_str:
                rows = list(cache_entry.get("rows") or [])
            else:
                rows = []
                try:
                    for bar in market_service.get_history(vt_symbol_map.get(symbol, symbol), start_date, today):
                        dt_value = bar.get("datetime")
                        rows.append(
                            {
                                "datetime": dt_value.date().isoformat() if hasattr(dt_value, "date") else str(dt_value),
                                "open": float(bar.get("open") or 0.0),
                                "high": float(bar.get("high") or 0.0),
                                "low": float(bar.get("low") or 0.0),
                                "close": float(bar.get("close") or 0.0),
                                "volume": float(bar.get("volume") or 0.0),
                            }
                        )
                except Exception:
                    logger.debug("[paper-composite] failed to load history for %s", symbol, exc_info=True)
                history_cache[symbol] = {"as_of": today_str, "rows": list(rows)}

            current_row = day_data.get(symbol) or {}
            if current_row:
                current_close = float(current_row.get("close") or 0.0)
                previous_close = float(current_row.get("prev_close") or current_close)
                if not rows or str(rows[-1].get("datetime"))[:10] != today_str:
                    rows = [
                        *rows,
                        {
                            "datetime": today_str,
                            "open": previous_close or current_close,
                            "high": max(current_close, previous_close),
                            "low": min(current_close, previous_close),
                            "close": current_close,
                            "volume": float(current_row.get("volume") or 0.0),
                        },
                    ]

            history_data[symbol] = rows

        return history_data

    def _execute_order(
        self,
        *,
        deployment_id: int,
        paper_account_id: int,
        user_id: int,
        composite_strategy_id: int,
        strategy_name: str,
        order: Order,
        constraints: MarketConstraints,
        gateway: Any,
        vt_symbol: str,
        rejected_keys: Optional[set[str]] = None,
    ) -> None:
        acct_svc = PaperAccountService()
        dao = OrderDao()
        ledger = PaperExecutionLedger()

        market_price = float(order.price or 0)
        if market_price <= 0:
            # SPEC-OPS-008: record the dropped order instead of silently
            # skipping it, so missing quotes are visible in the orders table
            # and through an alert.
            _throttled_warning(deployment_id, "[paper-composite] No price for %s, order rejected", order.symbol)
            # Record once per symbol+direction per day (the executor loop
            # re-emits the same order every poll cycle).
            rejected_key = f"{order.symbol}:{order.direction}"
            if rejected_keys is not None and rejected_key not in rejected_keys:
                rejected_keys.add(rejected_key)
                self._record_rejected_order(
                    deployment_id=deployment_id,
                    paper_account_id=paper_account_id,
                    user_id=user_id,
                    order=order,
                    fill_price=None,
                    reason="no_price",
                )
            return

        fill_price = constraints.calculate_fill_price(market_price, order.direction)
        amount = fill_price * order.quantity
        fee = constraints.calculate_commission(amount, order.direction)
        gateway_order_id: Optional[str] = None

        if gateway is not None:
            order_state = gateway.submit_order(
                PaperGatewayOrderRequest(
                    vt_symbol=vt_symbol,
                    direction=order.direction,
                    order_type="market",
                    volume=order.quantity,
                    price=fill_price,
                    metadata={
                        "strategy_name": strategy_name,
                        "composite_strategy_id": composite_strategy_id,
                        "reason": order.reason,
                    },
                )
            )
            gateway_order_id = order_state.order_id

        if order.direction == "buy":
            total_cost = amount + fee
            ok = acct_svc.freeze_funds(paper_account_id, total_cost)
            if not ok:
                if gateway_order_id and gateway is not None:
                    gateway.update_order_status(gateway_order_id, "rejected")
                _throttled_warning(deployment_id, "[paper-composite] Insufficient funds for buy on %s", order.symbol)
                # SPEC-OPS-008 parity with no-price rejections: record the
                # dropped order once per symbol+direction per day so the
                # deadlock is visible in the orders table and via an alert.
                rejected_key = f"{order.symbol}:{order.direction}"
                if rejected_keys is not None and rejected_key not in rejected_keys:
                    rejected_keys.add(rejected_key)
                    self._record_rejected_order(
                        deployment_id=deployment_id,
                        paper_account_id=paper_account_id,
                        user_id=user_id,
                        order=order,
                        fill_price=fill_price,
                        reason="insufficient_funds",
                    )
                return
            acct_svc.settle_buy(paper_account_id, total_cost, total_cost)
        else:
            pos_qty = ledger.get_position_quantity(paper_account_id, order.symbol)
            if pos_qty < order.quantity:
                if gateway_order_id and gateway is not None:
                    gateway.update_order_status(gateway_order_id, "rejected")
                _throttled_warning(
                    deployment_id,
                    "[paper-composite] Insufficient position for sell on %s: %d < %d",
                    order.symbol, pos_qty, order.quantity,
                )
                # Record the dropped sell so it is visible in the orders table
                # and via an alert instead of silently disappearing.
                rejected_key = f"{order.symbol}:{order.direction}"
                if rejected_keys is not None and rejected_key not in rejected_keys:
                    rejected_keys.add(rejected_key)
                    self._record_rejected_order(
                        deployment_id=deployment_id,
                        paper_account_id=paper_account_id,
                        user_id=user_id,
                        order=order,
                        fill_price=fill_price,
                        reason="insufficient_position",
                    )
                return
            proceeds = amount - fee
            acct_svc.settle_sell(paper_account_id, proceeds)

        today_str = date.today().isoformat()
        db_order_id = dao.create(
            user_id=user_id,
            symbol=order.symbol,
            direction=order.direction,
            order_type="market",
            quantity=order.quantity,
            price=fill_price,
            mode="paper",
            paper_account_id=paper_account_id,
            paper_deployment_id=deployment_id,
            buy_date=today_str if order.direction == "buy" else None,
        )
        dao.update_status(
            db_order_id,
            "filled",
            filled_quantity=order.quantity,
            avg_fill_price=fill_price,
            fee=fee,
        )
        dao.insert_trade(db_order_id, order.quantity, fill_price, fee)
        ledger.record_fill(
            user_id=user_id,
            paper_account_id=paper_account_id,
            deployment_id=deployment_id,
            order_id=db_order_id,
            symbol=order.symbol,
            direction=order.direction,
            quantity=order.quantity,
            price=fill_price,
            fee=fee,
            payload={
                "composite_strategy_id": composite_strategy_id,
                "gateway_order_id": gateway_order_id,
                "reason": order.reason,
            },
        )

        if gateway_order_id and gateway is not None:
            gateway.update_order_status(gateway_order_id, "filled")

    @staticmethod
    def _record_rejected_order(
        *,
        deployment_id: int,
        paper_account_id: int,
        user_id: int,
        order: Order,
        fill_price: Optional[float],
        reason: str,
    ) -> None:
        """Persist a rejected composite paper order and emit an alert."""
        try:
            dao = OrderDao()
            rejected_id = dao.create(
                user_id=user_id,
                symbol=order.symbol,
                direction=order.direction,
                order_type="market",
                quantity=order.quantity,
                price=fill_price,
                mode="paper",
                paper_account_id=paper_account_id,
                paper_deployment_id=deployment_id,
            )
            dao.update_status(
                rejected_id,
                "rejected",
                filled_quantity=0,
                avg_fill_price=0,
                fee=0,
            )

            from app.domains.autopilot.alerts import emit_autopilot_alert

            emit_autopilot_alert(
                f"paper order rejected ({reason}) deployment={deployment_id} "
                f"symbol={order.symbol} direction={order.direction} qty={order.quantity}",
                level="warning",
                dedupe_key=f"paper-{reason}:{deployment_id}:{order.symbol}:{order.direction}",
            )
        except Exception:
            logger.exception("[paper-composite] failed to record rejected order for %s", order.symbol)

    @staticmethod
    def _write_signal(
        *,
        user_id: int,
        paper_account_id: int,
        deployment_id: int,
        order: Order,
        reason: str,
    ) -> None:
        with connection("quantmate") as conn:
            conn.execute(
                text(
                    """
                    INSERT INTO paper_signals (user_id, paper_account_id, deployment_id, symbol,
                                               direction, quantity, suggested_price, reason, status)
                    VALUES (:uid, :paid, :did, :sym, :dir, :qty, :price, :reason, 'pending')
                    """
                ),
                {
                    "uid": user_id,
                    "paid": paper_account_id,
                    "did": deployment_id,
                    "sym": order.symbol,
                    "dir": order.direction,
                    "qty": order.quantity,
                    "price": order.price if order.price > 0 else None,
                    "reason": reason,
                },
            )
            conn.commit()