"""
Быстрые цены бирж для разбора hanbaoji888 (и будущего «снайпера»): по архиву стакан Polymarket опережает наш
Chainlink примерно на 2 с — значит, рынок (и он) смотрит на источник быстрее. Слушаем три публичных потока BTC
(ключи не нужны) и держим последнюю середину спроса/предложения с двумя временами — биржи и нашего приёма:
  bin  — Binance спот, btcusdt@bookTicker;
  binf — Binance фьючерсы (perp), btcusdt@bookTicker;
  cb   — Coinbase, BTC-USD ticker.
Пишет их src/hf.py (каждые 0.2 с в конце окон BTC). Поток упал или замолчал — переподключаемся сами.
v3.3.14: и ETH — bine (Binance спот, ethusdt@bookTicker). По bin и bine входит 🏃 Погоня-3: ей нужна цена прямо сейчас,
поэтому о каждом изменении сообщаем слушателям (add_listener), а не ждём опроса.
"""
from __future__ import annotations
import asyncio
import json
import logging
import time

import websockets

log = logging.getLogger("fastfeed")

_SPOT = ("wss://stream.binance.com:9443", "wss://data-stream.binance.vision")   # второй — если первый не держится
SOURCES = {              # источник -> (адреса по очереди, подписка)
    "bin": (tuple(u + "/ws/btcusdt@bookTicker" for u in _SPOT), None),
    "bine": (tuple(u + "/ws/ethusdt@bookTicker" for u in _SPOT), None),
    "binf": (("wss://fstream.binance.com/ws/btcusdt@bookTicker",), None),
    "cb": (("wss://ws-feed.exchange.coinbase.com",),
           {"type": "subscribe", "product_ids": ["BTC-USD"], "channels": ["ticker"]}),
}
SPOT = {"btc": "bin", "eth": "bine"}      # монета -> её спот Binance (🏃 Погоня-3)
STALE_MS = 5000
MAX_SPREAD = 0.001                        # спред спота шире 0.1% (обычно 0.00002%) — цену не берём
STALL_SEC = 15.0                          # поток молчит дольше — соединение мёртвое, открываем заново

# источник -> {"mid": цена, "ex_ms": время биржи, "rx_ms": время приёма}
last: dict[str, dict] = {}
status: dict[str, str] = {}
_listeners: list = []                     # fn(источник, середина) — на каждое сообщение


def add_listener(fn) -> None:
    if fn not in _listeners:
        _listeners.append(fn)


def now_ms() -> int:
    return int(time.time() * 1000)


def mid(src: str, max_age_ms: int = STALE_MS) -> float | None:
    v = last.get(src)
    if not v or now_ms() - v["rx_ms"] > max_age_ms:
        return None
    return v["mid"]


def spot(asset: str, max_age_ms: int = STALE_MS) -> float | None:
    """Цена монеты на споте Binance прямо сейчас (середина спроса/предложения) или None — нет или старая."""
    src = SPOT.get(asset)
    return mid(src, max_age_ms) if src else None


def spot_age(asset: str) -> float | None:
    """Сколько секунд назад пришла цена спота Binance."""
    v = last.get(SPOT.get(asset, ""))
    return max(0.0, (now_ms() - v["rx_ms"]) / 1000) if v else None


def parse(src: str, msg: dict) -> tuple[float, int | None] | None:
    """(середина, время биржи мс) из сообщения потока или None."""
    try:
        if src in ("bin", "bine", "binf"):
            b, a = float(msg["b"]), float(msg["a"])
            if src != "binf" and not 0 <= a - b <= MAX_SPREAD * b:      # пустой верх стакана — середина ничего не значит
                return None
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
    for fn in _listeners:
        try:
            fn(src, m)
        except Exception as exc:  # noqa: BLE001 — слушатель не должен ронять поток
            log.debug("fastfeed слушатель: %s", exc)


async def _watch(ws, src: str, opened: int) -> None:
    """Поток молчит STALL_SEC — закрыть соединение: сокет бывает «живым» без данных."""
    while True:
        await asyncio.sleep(3)
        rx = max(opened, (last.get(src) or {}).get("rx_ms", 0))
        if now_ms() - rx > STALL_SEC * 1000:
            status[src] = f"молчит {STALL_SEC:g} с"
            await ws.close()
            return


async def _run(src: str) -> None:
    urls, sub = SOURCES[src]
    backoff, n = 1, 0
    while True:
        started = time.monotonic()
        try:
            async with websockets.connect(urls[n % len(urls)], ping_interval=20, ping_timeout=20,
                                          max_size=2 ** 20) as ws:
                if sub:
                    await ws.send(json.dumps(sub))
                status[src] = "ok"
                watch = asyncio.create_task(_watch(ws, src, now_ms()))
                try:
                    async for raw in ws:
                        on_message(src, raw)
                finally:
                    watch.cancel()
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            status[src] = f"нет связи: {exc}"[:120]
            log.debug("fastfeed %s: %s", src, exc)
        if time.monotonic() - started > 60:
            backoff = 1
        else:
            n += 1                                # этот адрес не держится — следующий
        await asyncio.sleep(backoff)
        backoff = min(backoff * 2, 20)


async def run_forever() -> None:
    await asyncio.gather(*(_run(s) for s in SOURCES))


def status_line() -> str:
    def part(s):
        v = last.get(s)
        age = (now_ms() - v["rx_ms"]) / 1000 if v else None
        return f"{s} {'✅' if age is not None and age < 5 else '❌'}" + (f" {v['mid']:.1f}" if v else "")
    return ("Быстрые цены BTC: " + ", ".join(part(s) for s in SOURCES if s != "bine") + "; ETH: " + part("bine"))
