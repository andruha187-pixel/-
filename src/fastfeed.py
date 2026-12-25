"""
Быстрые цены: спот Binance прямо сейчас — BTC (bin, btcusdt@bookTicker) и ETH (bine, ethusdt@bookTicker), ключи не нужны. По ним
входят 🏃 Погоня-3 и всё, что считает запас (🏃 Погоня-4, 🧮, 🪂, ⚡): о каждом изменении сообщаем слушателям (add_listener), а не
ждём опроса. Поток упал или замолчал — переподключаемся сами.

Для 🛡 Сейфа — быстрая цена BTC в шкале Chainlink (fast_now): середина Binance (bin) и Coinbase (cb) минус их средний разрыв с
ценой, по которой считается исход, за последние FAST_BASIS_SEC с: они опережают её на 1–2 с. Coinbase отдельно не слушаем: её
цену передаёт exch_feed (v3.3.16; раньше было второе такое же подключение и поток фьючерсов только для записи).
"""
from __future__ import annotations
import asyncio
import json
import logging
import time
from collections import deque

import websockets

from config import settings
from src import chainlink_feed

log = logging.getLogger("fastfeed")

_SPOT = ("wss://stream.binance.com:9443", "wss://data-stream.binance.vision")   # второй — если первый не держится
SOURCES = {              # источник -> (адреса по очереди, подписка)
    "bin": (tuple(u + "/ws/btcusdt@bookTicker" for u in _SPOT), None),
    "bine": (tuple(u + "/ws/ethusdt@bookTicker" for u in _SPOT), None),
}
SPOT = {"btc": "bin", "eth": "bine"}      # монета -> её спот Binance
FAST_SOURCES = ("bin", "cb")              # быстрая цена BTC для 🛡: Binance спот + Coinbase
FAST_MAX_AGE_MS = 3000
FAST_BASIS_SEC = 15.0                     # разрыв с Chainlink — среднее за столько с
FAST_STEP_SEC = 0.2
FAST_LEAD_SEC = 20.0                      # …и нужен только на участке 🛡: начинаем за столько с до него
BASIS_MIN_POINTS = 10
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
    """(середина, время биржи мс) из сообщения Binance bookTicker или None."""
    try:
        b, a = float(msg["b"]), float(msg["a"])
        if not 0 <= a - b <= MAX_SPREAD * b:                 # пустой верх стакана — середина ничего не значит
            return None
        ex = msg.get("E") or msg.get("T")
        return (a + b) / 2, int(ex) if ex else None
    except (KeyError, TypeError, ValueError):
        return None


def put(src: str, price: float, ex_ms: int | None = None) -> None:
    last[src] = {"mid": price, "ex_ms": ex_ms, "rx_ms": now_ms()}


def on_message(src: str, raw) -> None:
    try:
        msg = json.loads(raw) if isinstance(raw, (str, bytes)) else raw
    except ValueError:
        return
    got = parse(src, msg)
    if got is None:
        return
    m, ex = got
    put(src, m, ex)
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


# ------------------------------------------- быстрая цена BTC для 🛡 ----

_basis: dict[str, deque] = {s: deque() for s in FAST_SOURCES}


def reset_basis() -> None:
    for dq in _basis.values():
        dq.clear()


def sample(now: float) -> None:
    """Разрыв «биржа − цена исхода» по каждой бирже — чтобы пересчитать быструю цену в ту же шкалу."""
    cl, age = chainlink_feed.latest("btc", now)
    fresh = cl is not None and age is not None and age <= settings.LOCK_CL_MAX_AGE_SEC
    for src in FAST_SOURCES:
        dq = _basis[src]
        m = mid(src, FAST_MAX_AGE_MS) if fresh else None
        if m is not None:
            dq.append((now, m - float(cl)))
        while dq and dq[0][0] < now - FAST_BASIS_SEC:
            dq.popleft()


def fast_now(asset: str) -> float | None:
    """Цена BTC по быстрым биржам в шкале цены исхода (среднее по Binance и Coinbase) или None."""
    if asset != "btc":
        return None
    ests = []
    for src in FAST_SOURCES:
        m = mid(src, FAST_MAX_AGE_MS)
        dq = _basis[src]
        if m is not None and len(dq) >= BASIS_MIN_POINTS:
            ests.append(m - sum(d for _t, d in dq) / len(dq))
    return sum(ests) / len(ests) if ests else None


async def _basis_loop() -> None:
    from src import strategies as S
    while True:
        pause = 2.0
        try:
            now = time.time()
            if S.on("safe") and 300 - now % 300 <= S.safe_hi("btc") + FAST_LEAD_SEC:
                sample(now)
                pause = FAST_STEP_SEC
        except Exception as exc:  # noqa: BLE001
            log.debug("разрыв с Chainlink: %s", exc)
        await asyncio.sleep(pause)


async def run_forever() -> None:
    await asyncio.gather(_basis_loop(), *(_run(s) for s in SOURCES))


def status_line() -> str:
    def part(s):
        v = last.get(s)
        age = (now_ms() - v["rx_ms"]) / 1000 if v else None
        return f"{s} {'✅' if age is not None and age < 5 else '❌'}" + (f" {v['mid']:.1f}" if v else "")
    return "Быстрые цены BTC: " + ", ".join(part(s) for s in FAST_SOURCES) + "; ETH: " + part("bine")
