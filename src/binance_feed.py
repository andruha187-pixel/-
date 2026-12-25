"""
Свечи Binance для ATR (публичный REST API, ключ не нужен).

Фолбэк на фьючерсы (fapi.binance.com): если спот ответил ошибкой (400/404), пробуем тот же символ на фьючерсном хосте.
v3.3.16: без pandas (60 МБ памяти ради одной формулы) и с одним соединением на все запросы — раньше на каждый открывали
новое.
"""
from __future__ import annotations

import httpx

from config import settings

_client: dict = {"http": None}


def symbol_for(asset: str) -> str:
    return f"{asset.upper()}USDT"


def reset() -> None:
    _client["http"] = None


async def _get_bars_from(base_url: str, symbol: str, interval: str, limit: int) -> list[tuple[float, float, float]]:
    if _client["http"] is None:
        _client["http"] = httpx.AsyncClient(timeout=10)
    url = f"{base_url}/fapi/v1/klines" if "fapi" in base_url else f"{base_url}/api/v3/klines"
    try:
        resp = await _client["http"].get(url, params={"symbol": symbol, "interval": interval, "limit": limit})
    except httpx.TransportError:
        _client["http"] = None                       # соединение сломалось — следующий запрос откроет новое
        raise
    resp.raise_for_status()
    return [(float(k[2]), float(k[3]), float(k[4])) for k in resp.json()]


async def get_bars(symbol: str, limit: int = 100, interval: str = "1m") -> list[tuple[float, float, float]]:
    """Свечи по порядку: [(максимум, минимум, закрытие)]; при ошибке на споте — фьючерсы, тот же символ."""
    try:
        return await _get_bars_from(settings.BINANCE_BASE_URL, symbol, interval, limit)
    except httpx.HTTPStatusError:
        return await _get_bars_from(settings.BINANCE_FUTURES_URL, symbol, interval, limit)
