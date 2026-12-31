"""AkShare 接口更名兼容层。

AkShare 自 1.20.44 起陆续对一批接口改名：新版本里访问旧名会直接抛
``AttributeError``（由模块级 ``__getattr__`` 给出改名的提示），而 requirements.txt
未固定版本，因此运行环境会随安装时间落到不同版本。本模块集中维护
「旧名 -> 新名」对照，调用方统一通过 :func:`resolve_ak_api` 获取接口函数，
从而同时兼容新旧版本 akShare。

优先使用旧名（兼容旧版本、既有配置键与单测 mock），旧名不可用时回退到新名。
"""

from __future__ import annotations

from typing import Any, Callable

# 旧接口名 -> (首选名, 回退名...)
AK_API_ALIASES: dict[str, tuple[str, ...]] = {
    "stock_zh_index_daily": ("stock_zh_index_daily", "index_zh_daily_sina"),
    "stock_zh_index_spot_em": ("stock_zh_index_spot_em", "index_zh_spot_em"),
    "stock_zh_index_spot_sina": ("stock_zh_index_spot_sina", "index_zh_spot_sina"),
    "forex_spot_em": ("forex_spot_em", "fx_realtime_em"),
    "futures_zh_spot": ("futures_zh_spot", "futures_zh_contract_realtime_sina"),
    "stock_hk_spot": ("stock_hk_spot", "stock_hk_spot_sina"),
    "crypto_js_spot": ("crypto_js_spot", "crypto_realtime_js"),
    "news_economic_baidu": ("news_economic_baidu", "macro_calendar_baidu"),
    "tool_trade_date_hist_sina": (
        "tool_trade_date_hist_sina",
        "calendar_trade_date_hist_sina",
    ),
}


def resolve_ak_api(ak_module: Any, api_name: str) -> Callable:
    """返回 ``ak_module`` 上 ``api_name`` 对应的可调用对象（自动兼容更名）。

    旧名优先：旧版本 akShare 上直接命中；新版本 akShare 上访问旧名会抛
    ``AttributeError``，此时回退到改名后的新接口。全部不可用时抛
    ``AttributeError``，调用方原有的异常处理路径不变。
    """
    candidates = AK_API_ALIASES.get(api_name, (api_name,))
    for attr in candidates:
        try:
            fn = getattr(ak_module, attr, None)
        except AttributeError:
            fn = None
        if fn is not None:
            return fn
    raise AttributeError(f"AkShare interface not available: {' / '.join(candidates)}")
