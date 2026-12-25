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

v3.3.12 — порядок по номерам. С перехода Polymarket на NEX (14.12) у снапшота book и у каждой записи price_change есть
epoch и seq (номер последнего изменения стакана токена). Живая лента 20.12 (BTC 5m, 3 сокета по 150–230 с): номера по
токену идут подряд без пропусков; снапшот с тем же номером совпадает с нашим стаканом из изменений 1:1; лучшие цены после
сообщения совпадают с полями best_bid/best_ask биржи 152 922 из 152 922; но изменения, уже включённые в пришедший раньше
снапшот, иногда приходят после него (24 за 150 с в тихий час) — без номеров бот применял их поверх снапшота и откатывал
уровни (фантомные дешёвые ask — «битый» стакан 19.12). Правила (docs.polymarket.com, Market Feed Sequencing): снапшот
старее нашего номера не применяем; изменения не новее номера пропускаем; пропуск номера, смена epoch, запись без номера —
пересобираем стакан токена: отписка + подписка → свежий снапшот, до него ничего не применяем и не входим.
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
# «не исполнились» (при свежей ленте — 3 из 3, при отставании >2 с — 1 из 7), а тест «покупает» по старым ценам.
# Рынки 5m монет из BOOK_WS_LANES (по умолчанию BTC и ETH — на них торгуют все стратегии) — каждый своим сокетом, всё
# остальное (другие монеты, 15m, 4h) — общим «main».
MAIN = "main"
LAG_FRESH_MS = 2000               # последнее сообщение ленты старше — о задержке «сейчас» не судим
LAG_BASE_EVERY_MS = 10_000        # «обычная» задержка (сеть + разница часов) пересчитывается не чаще
LAG_RECONNECT_COOLDOWN_MS = 30_000
LAG_BASE_MAX_MS = 1000.0
# v3.3.12 — молчание «шумного» сокета — тоже отставание: раньше сокет, замолчавший дольше LAG_FRESH_MS, считался
# «без опоздания» (19.12 01:03 стакан BTC простоял 8 с, а 🏃-2 пять раз стрелял по 0.50 при цене биржи 0.72–0.83).
BUSY_RATE = 20.0                  # сообщений в секунду (за 30 с) — сокет «шумный»
SILENT_BUSY_MS = 1500             # шумный сокет молчит дольше — стакан отстаёт как минимум на это молчание
# v3.3.12 — порядок ленты по номерам (epoch/seq, NEX с 14.12; правила — docs.polymarket.com «Market Feed Sequencing»):
# снапшот старее нашего номера не применяем, изменения не новее номера пропускаем, пропуск номера — стакан по токену
# пересобираем (отписка + подписка → свежий снапшот), до него изменения не применяем и не входим.
RESYNC_MIN_GAP_MS = 1000          # повторная просьба о снапшоте по токену — не чаще
RESYNC_RETRY_MS = 3000            # снапшот не пришёл — просим ещё раз (сторож)
RESYNC_WAIT_MS = 8000             # а после этого — переподключаем сокет
RESYNC_BEHIND_MS = 10_000         # пока ждём свежий снапшот — стакан «отстаёт» не меньше (входы закрыты)
PAIR_SUM_MIN = 0.99               # ask UP + ask DOWN ниже — стакан битый (у живого рынка сумма ≥ 1.00: стороны зеркальны)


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
        # v3.3.12: опоздание именно изменений стакана (price_change) — худшее за текущую и прошлую секунду: лента может
        # приходить «вперемешку» (часть сообщений свежая, часть на секунды позже), последнее сообщение этого не видит
        self.pc = [0, 0.0]                 # [секунда, худшее опоздание price_change в ней]
        self.pc_secs: deque = deque(maxlen=900)
        self.last_any_ms = 0               # последнее сообщение любого типа (молчание сокета)
        self.rate = 0.0                    # сообщений в секунду за последние 30 с (пересчёт раз в секунду)
        self.rate_at = 0
        self.cnt: dict[str, int] = {}      # счётчики с запуска: типы сообщений, байты, сбои порядка, пересборки
        self.waits: deque = deque(maxlen=500)   # (когда пришёл снапшот после пересборки, мс; сколько ждали, мс)

    def q(self) -> asyncio.Queue:
        if self.queue is None:
            self.queue = asyncio.Queue()
        return self.queue


_lanes: dict[str, _Lane] = {}
_lane_of: dict[str, str] = {}     # токен → сокет
_pair: dict[str, str] = {}        # токен → вторая сторона того же рынка (подписываются парой)
_resync_req: dict[str, int] = {}  # токен → когда последний раз просили свежий снапшот
_running = {"on": False}
_lane_tasks: set = set()          # сильные ссылки на задачи сокетов, созданных на ходу


def _bump(asset: str | None, key: str, n: int = 1, ln: "_Lane | None" = None) -> None:
    """Счётчик сокета токена (для 💓 здоровья): сбои порядка, пересборки и т. п."""
    if ln is None:
        ln = _lanes.get(_lane_of.get(asset or "", ""))
    if ln is not None:
        ln.cnt[key] = ln.cnt.get(key, 0) + n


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
    время биржи; без кошелька). Нужен замеру ⛓ (насколько позже потока приходит блокчейн)."""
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


def _seq(obj: dict) -> int | None:
    raw = obj.get("seq")
    if raw is None or raw == "":
        return None
    try:
        return int(raw)
    except (TypeError, ValueError):
        return None


def _apply_snapshot(asset: str, msg: dict) -> bool:
    """Снапшот book. v3.3.12: старее нашего номера (тот же epoch) — не применяем: иначе свежий стакан откатывался к
    состоянию секундной давности, а следом пришедшие изменения превращали его в «битый» (ask ниже bid). Пока ждём
    пересборку (await_ms), номер стоит на последнем применённом изменении — ответ на нашу подписку не старше его.
    True — применён."""
    old = _books.get(asset)
    seq, epoch = _seq(msg), msg.get("epoch")
    now = now_ms()
    if (old is not None and seq is not None and old.get("seq") is not None and epoch == old.get("epoch")
            and seq < old["seq"]):
        _bump(asset, "stale_snaps")
        return False
    if old is not None and old.get("await_ms"):
        ln = _lanes.get(_lane_of.get(asset, ""))
        if ln is not None:
            ln.waits.append((now, now - int(old["await_ms"])))
    tick = msg.get("tick_size") or msg.get("tickSize") or (old or {}).get("tick_size") or 0.01
    _books[asset] = {
        "bids": _level_map(msg.get("bids")),
        "asks": _level_map(msg.get("asks")),
        "received_ms": now,
        "tick_size": float(tick),
        "seq": seq,
        "epoch": epoch,
        "await_ms": 0,
    }
    return True


def _num(x) -> float | None:
    if x is None or x == "":
        return None
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def _best_ok(book: dict, srv_bid, srv_ask) -> bool:
    """Наш лучший bid/ask против лучших цен, которые биржа прислала в последней записи сообщения по токену (после всех
    записей сообщения они обязаны совпасть — проверено на живой ленте 20.12: 152 922 из 152 922). Пусто у нас — у
    биржи 0 / 1 / пусто."""
    sb, sa = _num(srv_bid), _num(srv_ask)
    bids, asks = book.get("bids") or {}, book.get("asks") or {}
    if bids:
        if sb is None or abs(max(bids) - sb) > 1e-9:
            return False
    elif sb not in (None, 0.0):
        return False
    if asks:
        if sa is None or abs(min(asks) - sa) > 1e-9:
            return False
    elif sa not in (None, 0.0, 1.0):
        return False
    return True


def _apply_delta(msg: dict) -> list[str]:
    """Применить изменения уровней. Возвращает токены, которых они коснулись.
    v3.3.12 — по номерам (epoch/seq) у каждой записи: до снапшота и не новее нашего номера — пропуск; номер через один,
    другой epoch или запись без номера у нумерованного стакана — стакан токена пересобираем (до свежего снапшота не
    применяем ничего). После сообщения — сверка лучших цен с полями best_bid/best_ask биржи."""
    touched: list[str] = []
    changes = msg.get("price_changes")
    if changes is None and isinstance(msg.get("changes"), list):        # старая схема: asset_id у всего сообщения
        changes = [dict(c, asset_id=msg.get("asset_id")) for c in msg["changes"] if isinstance(c, dict)]
    best: dict[str, tuple] = {}
    now = now_ms()
    for ch in changes or []:
        asset = str(ch.get("asset_id") or "")
        if not asset:
            continue
        book = _books.get(asset)
        if book is None:                         # снапшота ещё нет — по правилам ждём его (раньше стакан собирался из
            if asset in _lane_of:                # одних изменений и мог так и остаться неполным)
                _bump(asset, "pre_snap")
            continue
        if book.get("await_ms"):
            continue
        seq = _seq(ch)
        if seq is not None and book.get("seq") is not None:
            be, ce = book.get("epoch"), ch.get("epoch")
            if be is not None and ce is not None and be != ce:      # издатель перезапустился — номера с нуля
                _mark_await(asset, "epoch", now)
                continue
            if seq <= book["seq"]:
                _bump(asset, "old_deltas")
                continue
            if seq > book["seq"] + 1:
                _mark_await(asset, "gaps", now)
                continue
            book["seq"] = seq
        elif seq is None and book.get("seq") is not None:
            _mark_await(asset, "noseq", now)
            continue
        elif seq is not None:                    # снапшот был без номера, изменения с номером — начинаем счёт с них
            book["seq"], book["epoch"] = seq, ch.get("epoch")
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
        book["received_ms"] = now
        if asset not in touched:
            touched.append(asset)
        if "best_bid" in ch or "best_ask" in ch:
            best[asset] = (ch.get("best_bid"), ch.get("best_ask"))
        else:
            best.pop(asset, None)
    for asset, (sb, sa) in best.items():
        book = _books.get(asset)
        if book is None or book.get("await_ms") or _best_ok(book, sb, sa):
            continue
        _bump(asset, "best_bad")
        if _best_check_on():
            _mark_await(asset, "best", now)
    return touched


def _best_check_on() -> bool:
    try:
        from config import settings
        return bool(getattr(settings, "BOOK_BEST_CHECK", True))
    except Exception:  # noqa: BLE001
        return True


# ------------------------------------------------------- пересборка стакана (v3.3.12) ----

def _mark_await(asset: str, why: str, now: int | None = None, request: bool = True) -> bool:
    """Стакан токена больше не верен (пропуск номера, расхождение с биржей, битая пара): не применяем изменения и не
    входим, пока не придёт свежий снапшот; просим его отпиской+подпиской токена. False — стакана нет."""
    b = _books.get(asset)
    if b is None:
        return False
    now = now_ms() if now is None else now
    if not b.get("await_ms"):
        b["await_ms"] = now
        _bump(asset, why)
    if request:
        _request_snapshot([asset], now)
    return True


def _request_snapshot(assets: list[str], now: int | None = None) -> int:
    """Отписка + подписка токенов на их сокете: биржа присылает свежий снапшот («later subscribe frame always sends a
    book snapshot»). Не чаще RESYNC_MIN_GAP_MS по токену; сокет лежит — снапшоты придут при переподключении."""
    now = now_ms() if now is None else now
    by_lane: dict[str, list[str]] = {}
    for a in assets:
        name = _lane_of.get(a)
        if name is None or now - _resync_req.get(a, 0) < RESYNC_MIN_GAP_MS:
            continue
        _resync_req[a] = now
        by_lane.setdefault(name, []).append(a)
    sent = 0
    for name, ids in by_lane.items():
        ln = _lanes.get(name)
        if ln is None or not ln.ready.is_set():
            continue
        try:
            q = ln.q()
            q.put_nowait({"operation": "unsubscribe", "assets_ids": ids})
            q.put_nowait({"operation": "subscribe", "assets_ids": ids, "custom_feature_enabled": True})
        except asyncio.QueueFull:
            continue
        _bump(None, "resyncs", len(ids), ln)
        sent += len(ids)
    return sent


def resync(asset_ids, why: str = "pair_bad") -> int:
    """Стратегии нашли битый стакан (ask < bid или сумма ask сторон < PAIR_SUM_MIN): пересобрать токены. → сколько."""
    now = now_ms()
    marked = [a for a in asset_ids if a and _mark_await(a, why, now, request=False)]
    _request_snapshot(marked, now)                 # обе стороны — одной отпиской и одной подпиской
    return len(marked)


def awaiting(asset: str) -> bool:
    """Ждём свежий снапшот по токену (стакан пересобирается) — входить по нему нельзя."""
    b = _books.get(asset)
    return bool(b and b.get("await_ms"))


def pair_of(asset: str) -> str | None:
    return _pair.get(asset)


def pair_why(asset: str) -> str:
    """Стакан явно битый: у своей стороны ask ниже bid, или ask обеих сторон в сумме < PAIR_SUM_MIN (у живого рынка
    стороны зеркальны — сумма ≥ 1.00; по выгрузкам 18–20.12 иначе бывало только у BTC/ETH в часы отставания ленты:
    19.12 01:18 ask UP 0.33 при bid 0.75 — 🏃 и 🏃-2 «купили» в тесте, реал 10 раз «не исполнился» при цене 0.82–0.95).
    "" — всё согласовано (или нечего сверять)."""
    b = _books.get(asset)
    if not b:
        return ""
    asks, bids = b.get("asks") or {}, b.get("bids") or {}
    if not asks:
        return ""
    ask = min(asks)
    if bids and ask < max(bids) - 1e-9:
        return "стакан битый (ask ниже bid) — ждём свежий"
    other = _books.get(_pair.get(asset, ""))
    if other and other.get("asks") and ask + min(other["asks"]) < PAIR_SUM_MIN - 1e-9:
        return "стакан битый (ask сторон в сумме < 1) — ждём свежий"
    return ""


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
    ids = [a for a in asset_ids if a]
    if len(ids) == 2 and ids[0] != ids[1]:          # UP и DOWN одного рынка — для сверки пары (pair_why)
        _pair[ids[0]], _pair[ids[1]] = ids[1], ids[0]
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
        _resync_req.pop(a, None)
        if _pair.get(_pair.get(a, "")) == a:
            _pair.pop(_pair.pop(a), None)
        else:
            _pair.pop(a, None)
        by_lane.setdefault(name, []).append(a)
    for name, removed in by_lane.items():
        ln = _lanes[name]
        if ln.ready.is_set():
            try:
                ln.q().put_nowait({"operation": "unsubscribe", "assets_ids": removed})
            except asyncio.QueueFull:
                pass


# ------------------------------------------------------------------ задержка ленты (v3.3.10) ----

def _note_lag(ln: _Lane, recv_ms: int, server_ms: int | None, kind: str = "") -> None:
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
    if kind == "price_change":
        pc = ln.pc
        if pc[0] != sec:
            if pc[0]:
                ln.pc_secs.append((pc[0], pc[1]))
            ln.pc = [sec, lag]
        elif lag > pc[1]:
            pc[1] = lag


def _pc_recent_ms(ln: _Lane, now: int) -> float | None:
    """Худшее опоздание изменений стакана за текущую и прошлую секунду (мс, без вычета обычного); None — их не было."""
    sec = now // 1000
    worst = ln.pc[1] if ln.pc[0] and ln.pc[0] >= sec - 1 else None
    if ln.pc_secs and ln.pc_secs[-1][0] >= sec - 1:
        last = ln.pc_secs[-1][1]
        worst = last if worst is None else max(worst, last)
    return worst


def _lane_rate(ln: _Lane, now: int) -> float:
    """Сообщений (с отметкой биржи) в секунду за последние 30 с — пересчёт не чаще раза в секунду."""
    if now - ln.rate_at >= 1000 or not ln.rate_at:
        ln.rate_at = now
        lo = now // 1000 - 30
        n = ln.sec[3] if ln.sec[0] > lo else 0
        for x in reversed(ln.secs):
            if x[0] <= lo:
                break
            n += x[3]
        ln.rate = n / 30.0
    return ln.rate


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
    """Насколько лента сокета опаздывает сверх обычного (мс): последнее сообщение, а v3.3.12 — и худшее изменение стакана
    за последние 1–2 с; шумный сокет (≥ BUSY_RATE сообщений/с) молчит дольше SILENT_BUSY_MS — опаздывает не меньше этого
    молчания. 0 — нет данных или тихий сокет давно молчит."""
    now = now_ms() if now is None else now
    exc = 0.0
    if ln.last_lag_ms is not None and now - ln.last_recv_ms <= LAG_FRESH_MS:
        lag = ln.last_lag_ms
        pc = _pc_recent_ms(ln, now)
        if pc is not None and pc > lag:
            lag = pc
        exc = max(0.0, lag - lane_base_ms(ln, now))
    if ln.last_any_ms and ln.ready.is_set():
        silent = now - ln.last_any_ms
        if silent > SILENT_BUSY_MS and _lane_rate(ln, now) >= BUSY_RATE:
            exc = max(exc, float(silent))
    return exc


def behind_ms(asset: str, now: int | None = None) -> float:
    """На сколько мс (не меньше) наш стакан токена отстаёт от биржи: опоздание ленты его сокета сверх обычного, а если
    сокет упал и стакан после переподключения ещё не пришёл — сколько прошло с обрыва; стакан пересобирается (v3.3.12) —
    не меньше RESYNC_BEHIND_MS. 0 — отставания не видно."""
    now = now_ms() if now is None else now
    b = _books.get(asset)
    if b is not None and b.get("await_ms"):
        return float(max(RESYNC_BEHIND_MS, now - int(b["await_ms"])))
    ln = _lanes.get(_lane_of.get(asset, MAIN))
    if ln is None:
        return 0.0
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
        pcs = [x[1] for x in ln.pc_secs if x[0] * 1000 >= since_ms] + ([ln.pc[1]] if ln.pc[0] and
                                                                         ln.pc[0] * 1000 >= since_ms else [])
        waits = [w for t, w in ln.waits if t >= since_ms]
        out.append({"lane": name, "tokens": len(ln.subscribed), "msgs": sum(x[3] for x in rows),
                    "lag_p50": means[len(means) // 2] if means else None,
                    "lag_p90": worst[int(len(worst) * 0.9)] if worst else None,
                    "lag_max": worst[-1] if worst else None, "base_ms": base, "connects": ln.connects,
                    "lag_reconnects": ln.lag_reconnects, "up": ln.ready.is_set(),
                    # v3.3.12: худшее опоздание изменений стакана, счётчики с запуска (здоровье берёт разницу за минуту),
                    # самое долгое ожидание свежего снапшота после пересборки
                    "pc_lag_max": max(0.0, max(pcs) - base) if pcs else None, "cnt": dict(ln.cnt),
                    "await_max": max(waits) if waits else None})
    return out


CNT_TYPES = (("price_change", "pc"), ("last_trade_price", "ltp"), ("book", "book"), ("best_bid_ask", "bba"))


def types_text(cnt: dict) -> str:
    """Счётчики типов сообщений за период → «pc 81920 · ltp 2628 · book 2356 · bba 1212 · др 10 · 121.7 МБ»."""
    parts = [f"{short} {cnt.get('t:' + full, 0)}" for full, short in CNT_TYPES if cnt.get("t:" + full)]
    other = sum(v for k, v in cnt.items() if k.startswith("t:") and k[2:] not in {f for f, _ in CNT_TYPES})
    if other:
        parts.append(f"др {other}")
    if cnt.get("bytes"):
        parts.append(f"{cnt['bytes'] / 1e6:.1f} МБ")
    return " · ".join(parts)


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


def _awaiting_on(ln: _Lane) -> list[str]:
    return [a for a in ln.subscribed if (_books.get(a) or {}).get("await_ms")]


async def _watchdog(ws, ln: _Lane) -> None:
    """Страховка на случай, если сервер всё равно не прислал стакан по новому
    токену: переподключаемся — при коннекте уходит стартовое сообщение с
    ПОЛНЫМ списком подписки, и снапшоты приходят заново. v3.3.12: то же, если стакан пересобирается дольше
    RESYNC_WAIT_MS; раньше — раз в RESYNC_RETRY_MS повторная просьба о снапшоте."""
    while True:
        await asyncio.sleep(3)
        ts = now_ms()
        missing = _missing_books(ts, ln)
        waiting = _awaiting_on(ln)
        stuck = [a for a in waiting if ts - int(_books[a]["await_ms"]) > RESYNC_WAIT_MS]
        if (missing or stuck) and ts - ln.forced_ms > WATCHDOG_MIN_INTERVAL_MS:
            ln.forced_ms = ts
            if missing:
                log.warning("Нет стакана по %d токенам после подписки (сокет %s) — переподключаю WS", len(missing),
                            ln.name)
            else:
                log.warning("Стакан по %d токенам не пересобрался за %d с (сокет %s) — переподключаю WS", len(stuck),
                            RESYNC_WAIT_MS // 1000, ln.name)
            await ws.close()
            return
        retry = [a for a in waiting if ts - _resync_req.get(a, 0) >= RESYNC_RETRY_MS]
        if retry:
            _request_snapshot(retry, ts)


def _handle_message(msg: dict, recv_ms: int | None = None) -> None:
    """Обработка ОДНОГО объекта сообщения. Вызывается и напрямую (обычный
    dict), и поэлементно, если сервер прислал JSON-массив (см. ниже).
    recv_ms — когда сообщение пришло (наши часы)."""
    event_type = msg.get("event_type")
    touched: list[str] = []
    if event_type == "book":
        asset = str(msg.get("asset_id") or "")
        if asset and _apply_snapshot(asset, msg):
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
    Сокет «main» и по одному на каждую позицию BOOK_WS_LANES; сокет без токенов ждёт первой подписки.
    v3.3.16: _running — после создания полос. Раньше — до, и _lane() запускал сокет ещё раз: на каждую полосу их было по два с
    общей очередью подписок. По выгрузке 24.12 у BTC 15% минут всё приходило дважды (63 тыс. сообщений в минуту против 32 тыс.),
    а худшее опоздание стакана в такие минуты — 438 мс против 258."""
    _lane(MAIN)
    for name in lane_names():
        _lane(name)
    _running["on"] = True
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
                ln.pc, ln.last_any_ms = [0, 0.0], ts0
                ln.connects += 1
                ln.ready.set()             # до отправки: токен, подписанный, пока она идёт, уйдёт следом через очередь
                _ws_ready.set()
                await ws.send(json.dumps(first))
                log.info("Book stream connected | сокет %s | subscribed=%d", ln.name, len(ln.subscribed))
                sender_task = asyncio.create_task(_sender(ws, ln))
                watchdog_task = asyncio.create_task(_watchdog(ws, ln))
                try:
                    cnt = ln.cnt
                    async for raw in ws:
                        if not raw or raw == "PONG":
                            continue
                        recv_ms = now_ms()
                        ln.last_any_ms = recv_ms
                        cnt["bytes"] = cnt.get("bytes", 0) + len(raw)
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
                                et = msg.get("event_type")
                                key = "t:" + str(et)
                                cnt[key] = cnt.get(key, 0) + 1
                                if et != "book":   # снапшот может нести время прошлого изменения
                                    _note_lag(ln, recv_ms, _server_ms(msg), et)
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
