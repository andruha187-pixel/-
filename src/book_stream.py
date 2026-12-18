"""
Живой стакан Polymarket по WebSocket.

Токены рынка подписываем заранее — 🔁 запись окон находит рынок следующего
окна за полторы минуты до старта, — и держим соединение открытым: к моменту
входа цена уже лежит в памяти, обновлённая пушем с сервера, без REST-запроса
в момент решения.

Формат сообщений — по официальной документации Polymarket
(wss://ws-subscriptions-clob.polymarket.com/ws/market):
  {"type": "market", "assets_ids": [...], "custom_feature_enabled": true}
  -> event_type: "book" | "price_change" | "tick_size_change" | "last_trade_price"
"""
from __future__ import annotations
import asyncio
import heapq
import json
import logging
import time
from collections import deque

import websockets

log = logging.getLogger("book_stream")

WS_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
MAX_BOOK_AGE_MS = 3000        # старше этого — считаем стакан протухшим, идём в REST
RECONNECT_BACKOFF_SEC = 2

_books: dict[str, dict] = {}
_ws_ready = asyncio.Event()
WATCHDOG_NO_DATA_MS = 8000        # подписаны столько, а стакана так и нет — переподключаемся
WATCHDOG_MIN_INTERVAL_MS = 30000  # не чаще раза в 30 с

# v3.3.10 — несколько сокетов («полос»). Разбор выгрузок 18.12: с 14.12 лента биржи (стакан и сделки — одной лентой)
# приходит к боту с опозданием: медиана 0.8 с, четверть времени — дольше 4.7 с, до 20 с (13.12 — 25 мс). Опоздание
# копится и сбрасывается только при переподключении. Бот в это время видит стакан, которого уже нет: реальные FAK
# «не исполнились» (🔒 при свежей ленте — 3 из 3, при отставании >2 с — 1 из 7), а тест «покупает» по старым ценам.
# Рынки 5m монет из BOOK_WS_LANES (по умолчанию BTC и ETH — на них торгуют ⚡ 🏃 🔒 🛡) — каждый своим сокетом, всё
# остальное (другие монеты, 15m, 4h) — общим «main».
MAIN = "main"
LAG_FRESH_MS = 2000               # последнее сообщение ленты старше — о задержке «сейчас» не судим
LAG_BASE_EVERY_MS = 10_000        # «обычная» задержка (сеть + разница часов) пересчитывается не чаще
LAG_RECONNECT_COOLDOWN_MS = 30_000
LAG_BASE_MAX_MS = 1000.0


class _Lane:
    """Один сокет: свои токены, очередь подписок, сторож; задержка ленты — наш приём минус отметка биржи."""

    def __init__(self, name: str):
        self.name = name
        self.subscribed: set[str] = set()
        # Когда токен добавлен в подписку — чтобы сторож мог понять, что данные по нему так и не пришли (_watchdog).
        self.subscribed_at: dict[str, int] = {}
        # Рынок, который ещё не начался (бот подписывает следующее окно 5m заранее): стакана по нему может не быть до
        # старта — сторож до этого момента (мс) на такие токены не смотрит, иначе рвал бы сокет всем каждые 30 с.
        self.watch_after: dict[str, int] = {}
        self.queue: asyncio.Queue | None = None
        self.ready = asyncio.Event()
        self.has_subs = asyncio.Event()
        self.forced_ms = 0               # когда сторож или задержка последний раз рвали сокет
        self.down_ms = 0                 # когда сокет упал (0 — не падал)
        self.down_excess = 0.0           # на сколько лента опаздывала в момент обрыва
        self.connected_ms = 0
        self.connects = 0
        self.lag_reconnects = 0
        self.last_recv_ms = 0
        self.last_lag_ms: float | None = None
        self.over_since: int | None = None
        self.sec = [0, 0.0, 0.0, 0, 0.0]   # текущая секунда: [ключ, min, max, n, сумма]
        self.secs: deque = deque(maxlen=900)   # прошлые секунды (≈15 мин): (секунда, min, max, n, сумма)
        self.base_ms = 0.0
        self.base_at = 0

    def q(self) -> asyncio.Queue:
        if self.queue is None:
            self.queue = asyncio.Queue()
        return self.queue


_lanes: dict[str, _Lane] = {}
_lane_of: dict[str, str] = {}     # токен → сокет
_running = {"on": False}
_lane_tasks: set = set()          # сильные ссылки на задачи сокетов, созданных на ходу


def lane_names() -> list[str]:
    try:
        from config import settings
        raw = str(getattr(settings, "BOOK_WS_LANES", "") or "")
    except Exception:  # noqa: BLE001 — без конфига (разборы, тесты) — один сокет
        raw = ""
    return [x.strip().lower() for x in raw.replace(";", ",").split(",") if x.strip()]


def _lane(key: str | None) -> _Lane:
    name = str(key or "").lower()
    if name not in lane_names():
        name = MAIN
    ln = _lanes.get(name)
    if ln is None:
        ln = _lanes[name] = _Lane(name)
        if _running["on"]:
            try:
                t = asyncio.get_running_loop().create_task(_run_lane(ln))
                _lane_tasks.add(t)
                t.add_done_callback(_lane_tasks.discard)
            except RuntimeError:
                pass
    return ln
# Кому сообщать об изменении стакана токена: fn(asset_id, recv_ms, server_ms).
# server_ms — поле timestamp сообщения Polymarket (их часы), может быть None.
# Сейчас слушателей нет — крючок оставлен для исследований.
_listeners: list = []


_trade_listeners: list = []
# v3.3.10: последние сделки по токену (событие last_trade_price) — для разбора «не исполнился»: купил ли кто-то цену
# прямо перед нашим ордером. (наше время мс, их время мс, цена, акций, сторона тейкера)
TRADES_KEEP = 40
_trades: dict[str, deque] = {}


def add_trade_listener(fn) -> None:
    """Слушатель сделок: fn(msg, recv_ms) на каждое last_trade_price по подписанным токенам (цена, размер, сторона,
    время биржи; без кошелька). Нужен 👣 Следу."""
    if fn not in _trade_listeners:
        _trade_listeners.append(fn)


def remove_trade_listener(fn) -> None:
    if fn in _trade_listeners:
        _trade_listeners.remove(fn)


def add_listener(fn) -> None:
    if fn not in _listeners:
        _listeners.append(fn)


def remove_listener(fn) -> None:
    if fn in _listeners:
        _listeners.remove(fn)


def _server_ms(msg: dict) -> int | None:
    raw = msg.get("timestamp")
    try:
        ts = int(float(raw))
    except (TypeError, ValueError):
        return None
    if ts <= 0:
        return None
    return ts * 1000 if ts < 10**12 else ts


def now_ms() -> int:
    return int(time.time() * 1000)


def _level_map(levels) -> dict[float, float]:
    out = {}
    for lvl in levels or []:
        try:
            price = float(lvl.get("price"))
            size = float(lvl.get("size"))
        except (TypeError, ValueError, AttributeError):
            continue
        if size > 0:
            out[price] = size
    return out


def _apply_snapshot(asset: str, msg: dict) -> None:
    tick = msg.get("tick_size") or msg.get("tickSize") or _books.get(asset, {}).get("tick_size") or 0.01
    _books[asset] = {
        "bids": _level_map(msg.get("bids")),
        "asks": _level_map(msg.get("asks")),
        "received_ms": now_ms(),
        "tick_size": float(tick),
    }


def _apply_delta(msg: dict) -> list[str]:
    """Применить изменения уровней. Возвращает токены, которых они коснулись."""
    touched: list[str] = []
    for ch in msg.get("price_changes", []):
        asset = str(ch.get("asset_id") or "")
        if not asset:
            continue
        if asset not in touched:
            touched.append(asset)
        book = _books.setdefault(asset, {"bids": {}, "asks": {}, "received_ms": now_ms(), "tick_size": 0.01})
        try:
            price = float(ch.get("price"))
            size = float(ch.get("size"))
        except (TypeError, ValueError):
            continue
        side = str(ch.get("side", "")).upper()
        target = book["bids"] if side == "BUY" else book["asks"]
        if size <= 0:
            target.pop(price, None)
        else:
            target[price] = size
        book["received_ms"] = now_ms()
    return touched


def subscribe(asset_ids: list[str], watch_after_ms: int | None = None, lane: str | None = None) -> None:
    """Идемпотентно добавляем токены в подписку. lane — «монета:рынок» (например «btc:5m»): если она в BOOK_WS_LANES —
    свой сокет, иначе общий. Реально уходит в сокет, когда соединение поднято — если сокета ещё нет, он подхватит
    токены при коннекте (первым сообщением с полным списком). watch_after_ms — не ждать стакан по этим токенам раньше
    этого момента (рынок следующего окна, подписанный заранее; см. _watchdog)."""
    ln = _lane(lane)
    if watch_after_ms:
        for a in asset_ids:
            if a:
                _lanes[_lane_of.get(a, ln.name)].watch_after[a] = int(watch_after_ms)
    new_ids = [a for a in asset_ids if a and a not in _lane_of]
    if not new_ids:
        return
    ts = now_ms()
    for a in new_ids:
        _lane_of[a] = ln.name
        ln.subscribed.add(a)
        ln.subscribed_at[a] = ts
    ln.has_subs.set()
    # На УЖЕ открытом соединении Polymarket ждёт {"operation": "subscribe"}.
    # Повторное стартовое сообщение {"type": "market", ...} сервер на живом
    # сокете игнорирует — из-за этого после первого окна новые токены вообще
    # не получали стакан, и 28-29.09 бот 100% времени сидел на REST.
    if ln.ready.is_set():
        try:
            ln.q().put_nowait({"operation": "subscribe", "assets_ids": new_ids, "custom_feature_enabled": True})
        except asyncio.QueueFull:
            pass


def unsubscribe(asset_ids: list[str]) -> None:
    """Убираем токены истёкших окон из подписки — без этого подписка растёт неограниченно (каждое новое окно добавляет
    токены), и если у Polymarket есть лимит на размер подписки, новые токены в какой-то момент перестают получать данные
    вообще (реальный случай на хедж-боте, 2026-09-21: "нет цены в стакане" в 75-97% проверок после ~часа работы)."""
    by_lane: dict[str, list[str]] = {}
    for a in asset_ids:
        name = _lane_of.pop(a, None)
        if name is None:
            continue
        ln = _lanes[name]
        ln.subscribed.discard(a)
        ln.subscribed_at.pop(a, None)
        ln.watch_after.pop(a, None)
        _books.pop(a, None)
        by_lane.setdefault(name, []).append(a)
    for name, removed in by_lane.items():
        ln = _lanes[name]
        if ln.ready.is_set():
            try:
                ln.q().put_nowait({"operation": "unsubscribe", "assets_ids": removed})
            except asyncio.QueueFull:
                pass


# ------------------------------------------------------------------ задержка ленты (v3.3.10) ----

def _note_lag(ln: _Lane, recv_ms: int, server_ms: int | None) -> None:
    if not server_ms:
        return
    lag = float(recv_ms - server_ms)
    ln.last_recv_ms, ln.last_lag_ms = recv_ms, lag
    sec = recv_ms // 1000
    cur = ln.sec
    if cur[0] != sec:
        if cur[3]:
            ln.secs.append(tuple(cur))
        ln.sec = [sec, lag, lag, 1, lag]
    else:
        cur[1], cur[2], cur[3], cur[4] = min(cur[1], lag), max(cur[2], lag), cur[3] + 1, cur[4] + lag


def lane_base_ms(ln: _Lane, now: int | None = None) -> float:
    """«Обычная» задержка сокета — сеть плюс разница часов: 5-й процентиль посекундных минимумов за ~15 мин (если хотя
    бы двадцатая часть секунд была без очереди — это и есть «без очереди»), не больше LAG_BASE_MAX_MS: при часах,
    сверенных по NTP, сеть до биржи — десятки мс (выгрузки: 23 мс), а очередь не должна «прятаться» в обычное."""
    now = now_ms() if now is None else now
    if now - ln.base_at >= LAG_BASE_EVERY_MS or not ln.base_at:
        ln.base_at = now
        mins = sorted([x[1] for x in ln.secs] + ([ln.sec[1]] if ln.sec[3] else []))
        if mins:
            ln.base_ms = max(-3000.0, min(LAG_BASE_MAX_MS, mins[len(mins) // 20]))
    return ln.base_ms


def lane_excess_ms(ln: _Lane, now: int | None = None) -> float:
    """Насколько последнее сообщение сокета опоздало сверх обычного (мс); 0 — нет данных или лента давно молчит."""
    now = now_ms() if now is None else now
    if ln.last_lag_ms is None or now - ln.last_recv_ms > LAG_FRESH_MS:
        return 0.0
    return max(0.0, ln.last_lag_ms - lane_base_ms(ln, now))


def behind_ms(asset: str, now: int | None = None) -> float:
    """На сколько мс (не меньше) наш стакан токена отстаёт от биржи: опоздание ленты его сокета сверх обычного, а если
    сокет упал и стакан после переподключения ещё не пришёл — сколько прошло с обрыва. 0 — отставания не видно."""
    ln = _lanes.get(_lane_of.get(asset, MAIN))
    if ln is None:
        return 0.0
    now = now_ms() if now is None else now
    if ln.down_ms:
        b = _books.get(asset)
        if not ln.ready.is_set() or (b is not None and b.get("received_ms", 0) < ln.connected_ms):
            return float(max(0, now - ln.down_ms)) + ln.down_excess
    return lane_excess_ms(ln, now)


def _lag_reconnect_due(ln: _Lane, recv_ms: int) -> bool:
    """Лента сокета опаздывает сверх BOOK_LAG_RECONNECT_MS дольше BOOK_LAG_RECONNECT_SEC — пора переподключиться: очередь
    у биржи сбрасывается, снапшоты приходят свежими (иначе опоздание копится до ~20 с, пока не отвалится ping)."""
    try:
        from config import settings
        lim = float(getattr(settings, "BOOK_LAG_RECONNECT_MS", 0) or 0)
        hold = float(getattr(settings, "BOOK_LAG_RECONNECT_SEC", 3.0)) * 1000
    except Exception:  # noqa: BLE001
        return False
    if lim <= 0:
        return False
    if lane_excess_ms(ln, recv_ms) <= lim:
        ln.over_since = None
        return False
    if ln.over_since is None:
        ln.over_since = recv_ms
        return False
    if recv_ms - ln.over_since < hold or recv_ms - ln.forced_ms < LAG_RECONNECT_COOLDOWN_MS:
        return False
    ln.forced_ms, ln.over_since = recv_ms, None
    ln.lag_reconnects += 1
    return True


def lane_stats(since_ms: int, now: int | None = None) -> list[dict]:
    """По сокетам за период: токенов, сообщений, опоздание сверх обычного — медиана посекундных средних, 90-й процентиль
    и максимум посекундных худших (мс), обычная задержка, подключений, переподключений из-за опоздания."""
    now = now_ms() if now is None else now
    out = []
    for name in sorted(_lanes, key=lambda n: (n == MAIN, n)):
        ln = _lanes[name]
        base = lane_base_ms(ln, now)
        rows = [x for x in ln.secs if x[0] * 1000 >= since_ms] + ([tuple(ln.sec)] if ln.sec[3] and
                                                                 ln.sec[0] * 1000 >= since_ms else [])
        means = sorted(max(0.0, x[4] / x[3] - base) for x in rows)
        worst = sorted(max(0.0, x[2] - base) for x in rows)
        out.append({"lane": name, "tokens": len(ln.subscribed), "msgs": sum(x[3] for x in rows),
                    "lag_p50": means[len(means) // 2] if means else None,
                    "lag_p90": worst[int(len(worst) * 0.9)] if worst else None,
                    "lag_max": worst[-1] if worst else None, "base_ms": base, "connects": ln.connects,
                    "lag_reconnects": ln.lag_reconnects, "up": ln.ready.is_set()})
    return out


def get_book(asset: str) -> dict | None:
    return _books.get(asset)


def best_ask(asset: str) -> float | None:
    b = _books.get(asset)
    if not b or not b.get("asks"):
        return None
    return min(b["asks"])


def best_bid(asset: str) -> float | None:
    b = _books.get(asset)
    if not b or not b.get("bids"):
        return None
    return max(b["bids"])


def top_of_book(asset: str) -> tuple:
    """(лучший бид, объём на нём, лучший аск, объём на нём). None по отсутствующей стороне.
    Один проход по стакану — для записи точки пути (симуляция мейкера хочет и бид, и объёмы)."""
    b = _books.get(asset)
    if not b:
        return (None, None, None, None)
    bids, asks = b.get("bids") or {}, b.get("asks") or {}
    bid = max(bids) if bids else None
    ask = min(asks) if asks else None
    return (bid, bids.get(bid) if bid is not None else None,
            ask, asks.get(ask) if ask is not None else None)


def top_asks(asset: str, n: int = 3) -> list[tuple[float, float]]:
    """Лучшие n уровней asks [(цена, акций), …] по возрастанию цены."""
    b = _books.get(asset)
    if not b or not b.get("asks"):
        return []
    return heapq.nsmallest(n, b["asks"].items())


def feed_lag_ms(asset: str) -> float | None:
    """Последнее изменение стакана: на сколько мс позже их отметки времени оно к нам пришло (сеть + разница часов)."""
    b = _books.get(asset)
    return None if not b or b.get("feed_lag") is None else float(b["feed_lag"])


def recent_trades(asset: str, since_ms: int) -> list[tuple]:
    """Сделки по токену, пришедшие к нам не раньше since_ms (наши часы)."""
    return [t for t in _trades.get(asset, ()) if t[0] >= since_ms]


def _note_trade(msg: dict, recv: int) -> None:
    asset = str(msg.get("asset_id") or "")
    try:
        price, size = float(msg.get("price")), float(msg.get("size") or 0)
    except (TypeError, ValueError):
        return
    if asset:
        _trades.setdefault(asset, deque(maxlen=TRADES_KEEP)).append(
            (recv, _server_ms(msg), price, size, str(msg.get("side") or "").upper()))


def ask_liquidity_usdc(asset: str, depth_levels: int = 5) -> float:
    b = _books.get(asset)
    if not b or not b.get("asks"):
        return 0.0
    top = sorted(b["asks"].items())[:depth_levels]
    return sum(price * size for price, size in top)


def ask_liquidity_upto(asset: str, max_price: float) -> float:
    """Сумма price*size по уровням asks не дороже max_price — столько можно
    купить FOK-ордером с этим потолком."""
    b = _books.get(asset)
    if not b or not b.get("asks"):
        return 0.0
    return sum(price * size for price, size in b["asks"].items() if price <= max_price + 1e-9)


def tick_size(asset: str) -> float:
    b = _books.get(asset)
    return float(b["tick_size"]) if b and b.get("tick_size") else 0.01


def is_fresh(asset: str, max_age_ms: int = MAX_BOOK_AGE_MS) -> bool:
    b = _books.get(asset)
    if not b or not b.get("received_ms"):
        return False
    return (now_ms() - b["received_ms"]) <= max_age_ms


async def _sender(ws, ln: _Lane) -> None:
    while True:
        payload = await ln.q().get()
        await ws.send(json.dumps(payload))


def _missing_books(ts: int, ln: _Lane | None = None) -> list[str]:
    """Подписанные токены без стакана дольше WATCHDOG_NO_DATA_MS — считая от
    подписки, а у рынка следующего окна — от его старта (watch_after)."""
    lanes = [ln] if ln is not None else list(_lanes.values())
    return [a for x in lanes for a in x.subscribed if a not in _books
            and ts - max(x.subscribed_at.get(a, ts), x.watch_after.get(a, 0)) > WATCHDOG_NO_DATA_MS]


async def _watchdog(ws, ln: _Lane) -> None:
    """Страховка на случай, если сервер всё равно не прислал стакан по новому
    токену: переподключаемся — при коннекте уходит стартовое сообщение с
    ПОЛНЫМ списком подписки, и снапшоты приходят заново."""
    while True:
        await asyncio.sleep(3)
        ts = now_ms()
        missing = _missing_books(ts, ln)
        if missing and ts - ln.forced_ms > WATCHDOG_MIN_INTERVAL_MS:
            ln.forced_ms = ts
            log.warning("Нет стакана по %d токенам после подписки (сокет %s) — переподключаю WS", len(missing), ln.name)
            await ws.close()
            return


def _handle_message(msg: dict, recv_ms: int | None = None) -> None:
    """Обработка ОДНОГО объекта сообщения. Вызывается и напрямую (обычный
    dict), и поэлементно, если сервер прислал JSON-массив (см. ниже).
    recv_ms — когда сообщение пришло (наши часы)."""
    event_type = msg.get("event_type")
    touched: list[str] = []
    if event_type == "book":
        asset = str(msg.get("asset_id") or "")
        if asset:
            _apply_snapshot(asset, msg)
            touched = [asset]
    elif event_type == "price_change":
        touched = _apply_delta(msg)
    elif event_type == "tick_size_change":
        asset = str(msg.get("asset_id") or "")
        new_tick = msg.get("new_tick_size")
        if asset in _books and new_tick:
            _books[asset]["tick_size"] = float(new_tick)
    elif event_type == "last_trade_price":
        recv = now_ms() if recv_ms is None else recv_ms
        _note_trade(msg, recv)
        for fn in list(_trade_listeners):
            try:
                fn(msg, recv)
            except Exception as exc:  # noqa: BLE001
                log.debug("Слушатель сделок упал: %s", exc)
    if touched and event_type != "book":           # у снапшота отметка может быть временем прошлого изменения
        server = _server_ms(msg)
        if server:
            lag = float((now_ms() if recv_ms is None else recv_ms) - server)
            for asset in touched:
                if asset in _books:
                    _books[asset]["server_ms"], _books[asset]["feed_lag"] = server, lag
    if touched and _listeners:
        recv = now_ms() if recv_ms is None else recv_ms
        server = _server_ms(msg)
        for asset in touched:
            for fn in _listeners:
                try:
                    fn(asset, recv, server)
                except Exception as exc:  # noqa: BLE001 — слушатель не должен ронять поток
                    log.debug("Слушатель стакана упал: %s", exc)


async def run_forever() -> None:
    """Фоновая задача: держит сокеты живыми, переподключается при обрыве. Запускать один раз при старте бота (main.py).
    Сокет «main» и по одному на каждую позицию BOOK_WS_LANES; сокет без токенов ждёт первой подписки."""
    _running["on"] = True
    _lane(MAIN)
    for name in lane_names():
        _lane(name)
    tasks = [asyncio.create_task(_run_lane(ln)) for ln in list(_lanes.values())]
    try:
        await asyncio.gather(*tasks)
    finally:
        _running["on"] = False
        for t in tasks:
            t.cancel()


async def _run_lane(ln: _Lane) -> None:
    """Один сокет. Keepalive — protocol-level WS ping/pong (ping_interval/ping_timeout), а не наши собственные текстовые
    сообщения: сервер Polymarket разбирает КАЖДОЕ входящее сообщение в этом канале как JSON-запрос на подписку, и любая
    нестандартная строка (в т.ч. наш прежний текстовый "PING") валится с 1008 policy violation."""
    while True:
        await ln.has_subs.wait()
        try:
            async with websockets.connect(WS_URL, ping_interval=20, ping_timeout=20) as ws:
                q = ln.q()
                while not q.empty():                 # стартовое сообщение несёт полный список — старые запросы не нужны
                    q.get_nowait()
                first = {"type": "market", "assets_ids": sorted(ln.subscribed), "custom_feature_enabled": True}
                # Сбрасываем таймеры: после реконнекта снапшоты придут заново.
                ts0 = now_ms()
                for a in list(ln.subscribed):
                    ln.subscribed_at[a] = ts0
                ln.connected_ms, ln.over_since, ln.last_lag_ms = ts0, None, None   # опоздание старого сокета — забыть
                ln.connects += 1
                ln.ready.set()             # до отправки: токен, подписанный, пока она идёт, уйдёт следом через очередь
                _ws_ready.set()
                await ws.send(json.dumps(first))
                log.info("Book stream connected | сокет %s | subscribed=%d", ln.name, len(ln.subscribed))
                sender_task = asyncio.create_task(_sender(ws, ln))
                watchdog_task = asyncio.create_task(_watchdog(ws, ln))
                try:
                    async for raw in ws:
                        if not raw or raw == "PONG":
                            continue
                        recv_ms = now_ms()
                        try:
                            parsed = json.loads(raw)
                        except (json.JSONDecodeError, ValueError) as exc:
                            # Одно кривое/пустое сообщение НЕ должно рвать всё
                            # соединение — раньше именно так и происходило:
                            # json.loads("") -> исключение -> вылет из async for
                            # -> полный реконнект каждые несколько секунд, и в
                            # моменты разрыва бот не видел цену вообще.
                            log.debug("Пропускаю нераспарсенное сообщение стакана (%s): %r", exc, raw[:200])
                            continue
                        # Сервер иногда шлёт не один объект, а МАССИВ объектов
                        # разом (например, снапшот сразу по нескольким
                        # подписанным токенам при первом коннекте) — раньше
                        # это валило .get() на list и роняло всё соединение.
                        messages = parsed if isinstance(parsed, list) else [parsed]
                        for msg in messages:
                            if isinstance(msg, dict):
                                if msg.get("event_type") != "book":   # снапшот может нести время прошлого изменения
                                    _note_lag(ln, recv_ms, _server_ms(msg))
                                _handle_message(msg, recv_ms)
                        if _lag_reconnect_due(ln, recv_ms):
                            log.warning("Лента биржи (сокет %s) опаздывает на %.1f с — переподключаю", ln.name,
                                        lane_excess_ms(ln, recv_ms) / 1000)
                            await ws.close()
                            break
                finally:
                    sender_task.cancel()
                    watchdog_task.cancel()
                    _lane_down(ln)
        except Exception as exc:  # noqa: BLE001
            _lane_down(ln)
            log.warning("Book stream (сокет %s) disconnected (%s), reconnecting in %ss", ln.name, exc,
                        RECONNECT_BACKOFF_SEC)
            await asyncio.sleep(RECONNECT_BACKOFF_SEC)


def _lane_down(ln: _Lane) -> None:
    if ln.ready.is_set():
        ln.down_ms = now_ms()
        ln.down_excess = lane_excess_ms(ln, ln.down_ms)
    ln.ready.clear()
    if not any(x.ready.is_set() for x in _lanes.values()):
        _ws_ready.clear()


async def wait_ready(timeout: float = 5.0) -> bool:
    try:
        await asyncio.wait_for(_ws_ready.wait(), timeout=timeout)
        return True
    except asyncio.TimeoutError:
        return False
