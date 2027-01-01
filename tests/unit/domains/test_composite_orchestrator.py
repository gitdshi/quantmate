from app.domains.composite.orchestrator import CompositeStrategyOrchestrator, RiskRunner


def test_factor_expression_components_rank_and_rebalance_positions():
    orchestrator = CompositeStrategyOrchestrator(
        universe_components=[
            {
                "layer": "universe",
                "name": "volume_rank",
                "config": {
                    "factor_expression": "$volume / mean(volume, 3)",
                    "top_n": 1,
                },
            }
        ],
        trading_components=[
            {
                "layer": "trading",
                "name": "factor_trade",
                "config": {
                    "factor_expression": "$volume / mean(volume, 3)",
                    "top_n": 1,
                    "close_on_universe_exit": True,
                },
            }
        ],
        risk_components=[],
    )

    history_data = {
        "AAA": [
            {"datetime": "2025-01-01", "open": 10, "high": 10, "low": 10, "close": 10, "volume": 10},
            {"datetime": "2025-01-02", "open": 10, "high": 10, "low": 10, "close": 10, "volume": 10},
            {"datetime": "2025-01-03", "open": 10, "high": 10, "low": 10, "close": 10, "volume": 30},
        ],
        "BBB": [
            {"datetime": "2025-01-01", "open": 10, "high": 10, "low": 10, "close": 10, "volume": 10},
            {"datetime": "2025-01-02", "open": 10, "high": 10, "low": 10, "close": 10, "volume": 10},
            {"datetime": "2025-01-03", "open": 10, "high": 10, "low": 10, "close": 10, "volume": 10},
        ],
    }
    market_data = {
        "AAA": {"open": 10, "high": 10, "low": 10, "close": 10, "volume": 30},
        "BBB": {"open": 10, "high": 10, "low": 10, "close": 10, "volume": 10},
    }

    orders = orchestrator.run_day(
        trading_day="2025-01-03",
        all_symbols=["AAA", "BBB"],
        market_data=market_data,
        prices={"AAA": 10, "BBB": 10},
        cash=10_000,
        positions={"BBB": {"quantity": 100, "avg_cost": 10, "held_days": 3}},
        history_data=history_data,
    )

    assert {(order.symbol, order.direction) for order in orders} == {
        ("AAA", "buy"),
        ("BBB", "sell"),
    }


# ── Buy sizing must respect available cash (staging deadlock fix) ────────


def _risk_runner() -> RiskRunner:
    return RiskRunner(
        {"layer": "risk", "sub_type": "default", "name": "default_risk"},
    )


def test_buy_sizing_caps_allocation_to_available_cash():
    runner = _risk_runner()
    # portfolio_value = cash 4977 + 60000.SH position worth ~968k
    orders = runner.filter_and_size(
        signals=[{"symbol": "600018.SH", "direction": "buy", "strength": 1.0, "reason": "universe_select(u)"}],
        cash=4_977.0,
        positions={"600000.SH": {"quantity": 106_000, "avg_cost": 9.43}},
        prices={"600018.SH": 10.32, "600000.SH": 9.43},
    )
    # Before the fix the alloc was portfolio_value * 0.1 ≈ 96.8k and the
    # order was dropped downstream on insufficient funds (deadlock).
    # The 0.1% headroom keeps the fill affordable after slippage/commission.
    assert len(orders) == 1
    assert orders[0].quantity == int(4_977.0 * 0.999 / 10.32)  # 481 shares, cash-affordable


def test_buy_sizing_skips_orders_when_cash_exhausted():
    runner = _risk_runner()
    orders = runner.filter_and_size(
        signals=[
            {"symbol": "AAA", "direction": "buy", "strength": 1.0, "reason": "r"},
            {"symbol": "BBB", "direction": "buy", "strength": 1.0, "reason": "r"},
        ],
        cash=0.0,
        positions={},
        prices={"AAA": 10.0, "BBB": 20.0},
    )
    assert orders == []


def test_buy_sizing_shares_cash_across_multiple_buys():
    runner = _risk_runner()
    signals = [
        {"symbol": "AAA", "direction": "buy", "strength": 1.0, "reason": "r"},
        {"symbol": "BBB", "direction": "buy", "strength": 1.0, "reason": "r"},
    ]
    # Tight cash (5000): each buy is capped at portfolio_value * 0.1 = 500
    # (cash is not the binding constraint here), so both orders fit.
    orders = runner.filter_and_size(
        signals,
        cash=5_000.0,
        positions={},
        prices={"AAA": 10.0, "BBB": 40.0},
    )
    assert [(o.symbol, o.quantity) for o in orders] == [("AAA", 50), ("BBB", 12)]
    # Same signals with plenty of cash: both sized by max_position_pct.
    orders = runner.filter_and_size(
        signals,
        cash=1_000_000.0,
        positions={},
        prices={"AAA": 10.0, "BBB": 40.0},
    )
    assert [(o.symbol, o.quantity) for o in orders] == [("AAA", 10_000), ("BBB", 2_500)]


def test_buy_sizing_ignores_cash_when_alloc_smaller():
    runner = _risk_runner()
    orders = runner.filter_and_size(
        signals=[{"symbol": "AAA", "direction": "buy", "strength": 1.0, "reason": "r"}],
        cash=50_000.0,
        positions={},
        prices={"AAA": 10.0},
    )
    # portfolio_value (50k) * 0.1 = 5k < cash, so the standard sizing applies.
    assert orders[0].quantity == 500


# ── buy_all branch must emit sells on universe exit (staging no-sell fix) ──


def test_buy_all_emits_sell_for_universe_exit():
    """buy_all (no factor_expression) deployments must sell positions that
    dropped out of the universe — this is what kept deployment 10 long-only."""
    orchestrator = CompositeStrategyOrchestrator(
        universe_components=[
            {"layer": "universe", "name": "u", "config": {}},
        ],
        trading_components=[
            {"layer": "trading", "name": "t", "config": {"buy_all": True}},
        ],
        risk_components=[],
    )
    market_data = {
        "AAA": {"open": 10, "high": 10, "low": 10, "close": 10, "volume": 10},
        "BBB": {"open": 10, "high": 10, "low": 10, "close": 10, "volume": 10},
    }
    orders = orchestrator.run_day(
        trading_day="2025-01-03",
        all_symbols=["AAA", "BBB"],
        market_data=market_data,
        prices={"AAA": 10, "BBB": 10},
        cash=10_000,
        # CCC held but no longer in the universe -> must be sold.
        positions={"CCC": {"quantity": 100, "avg_cost": 10, "held_days": 3}},
        history_data=None,
    )
    assert {("CCC", "sell")} <= {(o.symbol, o.direction) for o in orders}
    sell = next(o for o in orders if o.symbol == "CCC")
    assert sell.quantity == 100  # sells must not be dropped by risk sizing


def test_risk_runner_passes_sell_through_without_price():
    """Sells have no price at signal time; the risk runner must not drop them."""
    runner = _risk_runner()
    orders = runner.filter_and_size(
        signals=[{"symbol": "CCC", "direction": "sell", "strength": 1.0, "reason": "universe_exit(t)"}],
        cash=1_000.0,
        positions={"CCC": {"quantity": 150, "avg_cost": 10.0}},
        prices={},  # no price for CCC — typical for universe-exit sells
    )
    assert [(o.symbol, o.direction, o.quantity) for o in orders] == [("CCC", "sell", 150)]


# ── A-share odd-lot rule: sells pass, buys round (zero-lot sell fix) ──────


def test_lot_size_sells_pass_through_unrounded():
    from app.domains.composite.market_constraints import MarketConstraints, Order

    mc = MarketConstraints(lot_size=100)
    orders = [
        Order(symbol="AAA", direction="sell", quantity=50, price=10.0),   # odd lot
        Order(symbol="BBB", direction="sell", quantity=120, price=10.0),  # not a lot multiple
        Order(symbol="CCC", direction="sell", quantity=0, price=10.0),    # zero qty dropped
    ]
    result = mc.apply_lot_size(orders)
    assert [(o.symbol, o.quantity) for o in result] == [("AAA", 50), ("BBB", 120)]


def test_lot_size_buys_still_round_to_lots():
    from app.domains.composite.market_constraints import MarketConstraints, Order

    mc = MarketConstraints(lot_size=100)
    orders = [
        Order(symbol="AAA", direction="buy", quantity=150, price=10.0),
        Order(symbol="BBB", direction="buy", quantity=80, price=10.0),
    ]
    result = mc.apply_lot_size(orders)
    assert [(o.symbol, o.quantity) for o in result] == [("AAA", 100)]

# ── Turnover cap + sells-before-buys cash recycling (cost-aware sizing) ────


def _cap_orchestrator(max_daily_replacements: int):
    return CompositeStrategyOrchestrator(
        universe_components=[
            {
                "layer": "universe",
                "name": "u",
                "config": {"symbols": ["AAA", "BBB", "CCC", "DDD"]},
            }
        ],
        trading_components=[
            {
                "layer": "trading",
                "name": "factor_trade",
                "config": {
                    "factor_expression": "close",
                    "direction": 1.0,
                    "top_n": 2,
                    "close_on_universe_exit": True,
                    "max_daily_replacements": max_daily_replacements,
                },
            }
        ],
        risk_components=[],
    )


def _cap_market_data():
    # Ranks today: AAA(40) > BBB(30) > CCC(20) > DDD(10); target top-2 = AAA, BBB.
    return {
        "AAA": {"open": 40.0, "high": 40.0, "low": 40.0, "close": 40.0, "volume": 100.0},
        "BBB": {"open": 30.0, "high": 30.0, "low": 30.0, "close": 30.0, "volume": 100.0},
        "CCC": {"open": 20.0, "high": 20.0, "low": 20.0, "close": 20.0, "volume": 100.0},
        "DDD": {"open": 10.0, "high": 10.0, "low": 10.0, "close": 10.0, "volume": 100.0},
    }


def _cap_positions():
    # BBB is still a target; CCC (rank 2) and DDD (rank 3) dropped out.
    return {
        "BBB": {"quantity": 100, "avg_cost": 30.0, "held_days": 2},
        "CCC": {"quantity": 100, "avg_cost": 20.0, "held_days": 2},
        "DDD": {"quantity": 100, "avg_cost": 10.0, "held_days": 2},
    }


def test_turnover_cap_limits_daily_replacements():
    orchestrator = _cap_orchestrator(max_daily_replacements=1)
    orders = orchestrator.run_day(
        trading_day="2025-01-03",
        all_symbols=["AAA", "BBB", "CCC", "DDD"],
        market_data=_cap_market_data(),
        prices={"AAA": 40.0, "BBB": 30.0, "CCC": 20.0, "DDD": 10.0},
        cash=0.0,
        positions=_cap_positions(),
    )
    pairs = {(o.symbol, o.direction) for o in orders}
    # Only the worst-ranked dropout (DDD) is replaced by the best entrant (AAA).
    assert pairs == {("AAA", "buy"), ("DDD", "sell")}


def test_without_turnover_cap_every_dropout_sells():
    orchestrator = _cap_orchestrator(max_daily_replacements=0)
    orders = orchestrator.run_day(
        trading_day="2025-01-03",
        all_symbols=["AAA", "BBB", "CCC", "DDD"],
        market_data=_cap_market_data(),
        prices={"AAA": 40.0, "BBB": 30.0, "CCC": 20.0, "DDD": 10.0},
        cash=0.0,
        positions=_cap_positions(),
    )
    pairs = {(o.symbol, o.direction) for o in orders}
    assert pairs == {("AAA", "buy"), ("CCC", "sell"), ("DDD", "sell")}


def test_risk_runner_reinvests_sell_proceeds_same_day():
    runner = RiskRunner(
        {
            "layer": "risk",
            "name": "risk",
            "config": {"max_position_pct": 0.1, "max_total_positions": 10},
        }
    )
    orders = runner.filter_and_size(
        signals=[
            # Sell signal before buy signal in the raw stream on purpose.
            {"symbol": "AAA", "direction": "sell", "strength": 1.0, "reason": "universe_exit(t)"},
            {"symbol": "BBB", "direction": "buy", "strength": 1.0, "reason": "factor_rank(t)"},
        ],
        cash=0.0,  # fully invested: buys used to be skipped, then cash sat idle
        positions={"AAA": {"quantity": 1000, "avg_cost": 10.0}},
        prices={"AAA": 10.0, "BBB": 20.0},
    )
    assert [o.direction for o in orders] == ["sell", "buy"]
    assert orders[0].symbol == "AAA" and orders[0].quantity == 1000
    # Proceeds (10_000) freed a slot, and buy sizing sees the portfolio value
    # (10_000 * 0.1 = 1_000) funded by the same-day sale.
    buy = orders[1]
    assert buy.symbol == "BBB" and buy.quantity == 50


def test_stamp_duty_rate_matches_current_a_share_rule():
    from app.domains.composite.market_constraints import MarketConstraints

    mc = MarketConstraints()
    assert mc.stamp_tax_rate == 0.0005
    # 100k sell: 0.03% commission (30) + 0.05% stamp duty (50) = 80.
    assert mc.calculate_commission(100_000.0, "sell") == 80.0
