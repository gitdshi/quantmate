"""Tests for AkShare renamed-interface compatibility helper."""

from __future__ import annotations

from unittest.mock import MagicMock

import pandas as pd
import pytest

from app.infrastructure.akshare_compat import AK_API_ALIASES, resolve_ak_api


class _NewOnlyAk:
    """Mimics AkShare >= 1.20.44: old names raise AttributeError on access."""

    def __init__(self):
        for old_name, aliases in AK_API_ALIASES.items():
            new_name = aliases[-1]
            setattr(self, new_name, MagicMock(name=new_name))

    def __getattr__(self, name):
        raise AttributeError(f"{name} 已在 1.20.44 更名，请改用新接口")


class _OldOnlyAk:
    """Mimics AkShare < 1.20.44: only the legacy names exist."""

    def __init__(self):
        for old_name in AK_API_ALIASES:
            setattr(self, old_name, MagicMock(name=old_name))


def test_resolve_prefers_legacy_name_when_present():
    ak = _OldOnlyAk()
    assert resolve_ak_api(ak, "stock_zh_index_daily") is ak.stock_zh_index_daily


def test_resolve_falls_back_to_renamed_api():
    ak = _NewOnlyAk()
    assert resolve_ak_api(ak, "stock_zh_index_daily") is ak.index_zh_daily_sina
    assert resolve_ak_api(ak, "forex_spot_em") is ak.fx_realtime_em


@pytest.mark.parametrize("old_name", sorted(AK_API_ALIASES))
def test_every_alias_resolves_on_new_only_module(old_name):
    ak = _NewOnlyAk()
    fn = resolve_ak_api(ak, old_name)
    assert fn is getattr(ak, AK_API_ALIASES[old_name][-1])


def test_resolve_unknown_name_passthrough_and_missing_raises():
    ak = _OldOnlyAk()
    ak.custom_api = MagicMock()
    assert resolve_ak_api(ak, "custom_api") is ak.custom_api
    with pytest.raises(AttributeError, match="missing_api"):
        resolve_ak_api(ak, "missing_api")


def test_ingest_index_daily_uses_renamed_interface(monkeypatch):
    import app.datasync.service.akshare_ingest as m

    ak = _NewOnlyAk()
    ak.index_zh_daily_sina.return_value = pd.DataFrame()
    monkeypatch.setattr(m, "ak", ak)
    monkeypatch.setattr(m, "audit_start", lambda *a, **k: 1)
    monkeypatch.setattr(m, "audit_finish", lambda *a, **k: None)
    monkeypatch.setattr(m, "call_ak", lambda name, fn, **kw: fn(**kw))

    rows = m.ingest_index_daily("sh000300")
    assert rows == 0
    ak.index_zh_daily_sina.assert_called_once_with(symbol="sh000300")


def test_quote_fx_uses_renamed_interface(monkeypatch):
    from app.domains.market import realtime_quote_service as q

    ak = _NewOnlyAk()
    ak.fx_realtime_em.return_value = pd.DataFrame(
        [
            {
                "代码": "EURUSD",
                "名称": "EUR/USD",
                "最新价": 1.1,
                "涨跌额": 0.1,
                "涨跌幅": 1.0,
                "今开": 1.0,
                "最高": 1.2,
                "最低": 0.9,
                "昨收": 1.0,
            }
        ]
    )
    monkeypatch.setattr(q, "ak", ak)
    monkeypatch.setattr(q, "_fetch_akshare_with_timeout", lambda fn, key: fn())

    svc = q.RealtimeQuoteService()
    quote = svc._quote_fx("eur/usd")
    assert quote["symbol"] == "EURUSD"
    assert quote["price"] == 1.1
    ak.fx_realtime_em.assert_called_once()
