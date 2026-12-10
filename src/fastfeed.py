"""
Быстрые цены бирж для разбора hanbaoji888 (и будущего «снайпера»): по архиву стакан Polymarket опережает наш
Chainlink примерно на 2 с — значит, рынок (и он) смотрит на источник быстрее. Слушаем три публичных потока BTC
(ключи не нужны) и держим последнюю середину спроса/предложения с двумя временами — биржи и нашего приёма:
  bin  — Binance спот, btcusdt@bookTicker;
  binf — Binance фьючерсы (perp), btcusdt@bookTicker;
  cb   — Coinbase, BTC-USD ticker.
Пишет их src/hf.py (каждые 0.2 с в конце окон BTC). Поток упал — переподключаемся сам, на торговлю это не влияет.
"""
from __future__ import annotations
import asyncio
import json
import logging
import time

import websockets

log = logging.getLogger("fastfeed")

SOURCES = {
    "bin": ("wss://stream.binance.com:9443/ws/btcusdt@bookTicker", None),
    "binf": ("wss://fstream.binance.com/ws/btcusdt@bookTicker", None),
    "cb": ("wss://ws-feed.exchange.coinbase.com",
           {"type": "subscribe", "product_ids": ["BTC-USD"], "channels": ["ticker"]}),
}
STALE_MS = 5000

# источник -> {"mid": цена, "ex_ms": время биржи, "rx_ms": время приёма}
last: dict[str, dict] = {}
status: dict[str, str] = {}


def now_ms() -> int:
    return int(time.time() * 1000)


def mid(src: str, max_age_ms: int = STALE_MS) -> float | None:
    v = last.get(src)
    if not v or now_ms() - v["rx_ms"] > max_age_ms:
        return None
    return v["mid"]


def parse(src: str, msg: dict) -> tuple[float, int | None] | None:
    """(середина, время биржи мс) из сообщения потока или None."""
    try:
        if src in ("bin", "binf"):
            b, a = float(msg["b"]), float(msg["a"])
            ex = msg.get("E") or msg.get("T")
            return (a + b) / 2, int(ex) if ex else None
        if src == "cb" and msg.get("type") == "ticker":
            b, a = float(msg["best_bid"]), float(msg["best_ask"])
            ex = None
            t = msg.get("time")
            if t:
                from datetime import datetime
                ex = int(datetime.fromisoformat(t.replace("Z", "+00:00")).timestamp() * 1000)
            return (a + b) / 2, ex
    except (KeyError, TypeError, ValueError):
        return None
    return None


def on_message(src: str, raw) -> None:
    try:
        msg = json.loads(raw) if isinstance(raw, (str, bytes)) else raw
    except ValueError:
        return
    got = parse(src, msg)
    if got is None:
        return
    m, ex = got
    last[src] = {"mid": m, "ex_ms": ex, "rx_ms": now_ms()}


async def _run(src: str) -> None:
    url, sub = SOURCES[src]
    backoff = 1
    while True:
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=20, max_size=2 ** 20) as ws:
                if sub:
                    await ws.send(json.dumps(sub))
                status[src] = "ok"
                backoff = 1
                async for raw in ws:
                    on_message(src, raw)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            status[src] = f"нет связи: {exc}"[:120]
            log.debug("fastfeed %s: %s", src, exc)
        await asyncio.sleep(backoff)
        backoff = min(backoff * 2, 60)


async def run_forever() -> None:
    await asyncio.gather(*(_run(s) for s in SOURCES))


def status_line() -> str:
    parts = []
    for s in SOURCES:
        v = last.get(s)
        age = (now_ms() - v["rx_ms"]) / 1000 if v else None
        parts.append(f"{s} {'✅' if age is not None and age < 5 else '❌'}" + (f" {v['mid']:.1f}" if v else ""))
    return "Быстрые цены BTC: " + ", ".join(parts)
