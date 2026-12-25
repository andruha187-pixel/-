"""
Окна рынков Up/Down 5m — BTC и ETH.

По каждой монете — текущее окно (страйк = цена на старте, путь каждые REC_STEP_SEC секунд с REC_FROM_SEC до REC_TO_SEC до
конца) и следующее: его рынок ищем сразу после старта текущего (Gamma не ответила — есть время повторить), а стакан
подписываем за SUBSCRIBE_SEC до открытия — к старту он уже живой. Исход: ранний — сразу после конца окна (стакан последних
секунд, иначе по формуле Polymarket: средняя Chainlink за последние 60 с окна против средней за 60 с до старта; нет точек —
конец vs страйк), официальный (Gamma) — через 1.5 мин.

v3.3.16: окна 4h, 15m и запись стакана до открытия убраны (раньше стакан следующего окна слушали все 5 минут) — ими не
пользовалась ни одна стратегия, а биржа присылала по ним сообщения круглые сутки.
"""
from __future__ import annotations
import asyncio
import json
import logging
import time
from collections import defaultdict
from dataclasses import dataclass, field

from config import settings
from src import atr_feed, book_stream, chainlink_feed, exch_feed, market_discovery, storage

log = logging.getLogger("windows")

STEP = 300
LABEL = "5m"
PREFETCH_SEC = 295            # рынок следующего окна ищем сразу после старта текущего…
PREFETCH_RETRY_SEC = 10       # …и снова каждые 10 с, если его ещё нет
SUBSCRIBE_SEC = 45            # стакан следующего окна подписываем за столько с до открытия
DISCOVERY_RETRY_SEC = 5
LATE_RETRY_SEC = 30
BOOK_WINDOW_SEC = 12.0        # исход по стакану: читаем в последние 12 с…
BOOK_LAST_SEC = 3.0           # …и верим чтению не раньше чем за 3 с до конца
BOOK_LO, BOOK_HI = 0.03, 0.97
EARLY_WAIT_SEC = 30
STRIKE_WAIT_SEC = 10
FLUSH_EVERY_SEC = 30
SETTLE_LAG_SEC = 90
SETTLE_MAX_AGE_SEC = 2 * 86400
REQUEST_PAUSE_SEC = 0.2
UNSUPPORTED_AFTER = 3
UNSUPPORTED_SKIP_SEC = 6 * 3600


@dataclass
class Win:
    asset: str
    start: int
    end: int
    slug: str
    up: str
    down: str
    tf: str = LABEL
    strike: float | None = None
    path: list = field(default_factory=list)
    last_rec_t: float = 1e9
    book_res: str | None = None
    book_res_t: float = 0.0
    early_set: bool = False
    watched: bool = False                            # стакан подписан
    last_flush: float = 0.0


_cur: dict[str, Win] = {}
_next: dict[str, Win] = {}
_pending: list[Win] = []
_outcomes: dict[tuple[str, int], str] = {}           # (монета, старт 5m) -> ранний/официальный исход
_prefetch_at: dict[tuple[str, int], float] = {}
_retry_at: dict[tuple, float] = {}
_busy: set = set()
_tasks: set = set()
_last_start: dict[str, int] = {}
_fails: dict[str, int] = defaultdict(int)
_skip_until: dict[str, float] = {}
_supported: set = set()
stats = {"windows": 0, "striked": 0, "early": 0, "official": 0, "errors": 0, "last_error": ""}


def reset() -> None:
    for d in (_cur, _next, _outcomes, _prefetch_at, _retry_at, _last_start, _fails, _skip_until):
        d.clear()
    _pending.clear()
    _busy.clear()
    _supported.clear()
    for k in stats:
        stats[k] = "" if k == "last_error" else 0


# ---------------------------------------------------------------- время ----

def start5(now: float) -> int:
    return int(now // STEP) * STEP


def slug_for(asset: str, start: int, label: str = LABEL) -> str:
    return f"{asset}-updown-{label}-{start}"


def _num(v, digits: int = 8):
    return None if v is None else float(f"{v:.{digits}g}")


# --------------------------------------------------------------- задачи ----

def _task_done(task: asyncio.Task) -> None:
    _tasks.discard(task)
    if not task.cancelled() and task.exception() is not None:
        log.warning("windows: фоновая задача упала: %s", task.exception())


def _spawn(coro) -> None:
    task = asyncio.create_task(coro)
    _tasks.add(task)
    task.add_done_callback(_task_done)


async def drain() -> None:
    while _tasks:
        await asyncio.gather(*list(_tasks), return_exceptions=True)


# ----------------------------------------------------------- доступ ----

def current(asset: str, now: float | None = None) -> Win | None:
    """Текущее окно 5m монеты (если рынок найден)."""
    now = time.time() if now is None else now
    w = _cur.get(asset)
    return w if w is not None and w.start == start5(now) else None


def outcome(asset: str, start: int) -> str | None:
    """Исход окна 5m: ранний (сразу после конца) или официальный; None — ещё не знаем."""
    o = _outcomes.get((asset, start))
    if o:
        return o
    o = storage.window_outcome(asset, start, early_ok=True)
    if o:
        _outcomes[(asset, start)] = o
    return o


def book_winner(up: str, down: str) -> str | None:
    ua, da = book_stream.best_ask(up), book_stream.best_ask(down)
    if da is not None and da <= BOOK_LO and (ua is None or ua >= BOOK_HI):
        return "UP"
    if ua is not None and ua <= BOOK_LO and (da is None or da >= BOOK_HI):
        return "DOWN"
    return None


# ----------------------------------------------------------- рынки 5m ----

async def _fetch(asset: str, start: int, label: str, end: int) -> Win | None:
    try:
        toks = await market_discovery.get_window_tokens(asset, label, start)
    except Exception as exc:  # noqa: BLE001 — Gamma недоступна: попробуем позже
        stats["errors"] += 1
        stats["last_error"] = f"{asset} {label}: {exc}"[:200]
        return None
    if not toks:
        return None
    up, down = toks
    return Win(asset, start, end, slug_for(asset, start, label), up, down, tf=label)


def _watch(w: Win) -> None:
    """Подписать стакан окна (один раз). v3.3.10: BTC/ETH 5m — свой сокет (BOOK_WS_LANES)."""
    if w.watched or not settings.USE_LIVE_BOOK_STREAM:
        return
    w.watched = True
    book_stream.subscribe([w.up, w.down], watch_after_ms=int(w.start * 1000) if w.start > time.time() else None,
                          lane=f"{w.asset}:{w.tf}")


def _release(w: Win | None) -> None:
    if w is None or not w.watched:
        return
    busy = set()
    for d in (_cur, _next):
        o = d.get(w.asset)
        if o is not None and o is not w:
            busy |= {o.up, o.down}
    toks = [t for t in (w.up, w.down) if t not in busy]
    if toks:
        book_stream.unsubscribe(toks)


def _maybe(key: tuple, coro_fn, retry: float, now: float) -> None:
    if key in _busy or now < _retry_at.get(key, 0):
        return
    _busy.add(key)
    _retry_at[key] = now + retry
    if len(_retry_at) > 3000:
        for k in [k for k, v in _retry_at.items() if v < now - 86400]:
            _retry_at.pop(k, None)

    async def run():
        try:
            await coro_fn()
        finally:
            _busy.discard(key)
    _spawn(run())


def _open_current(asset: str, start: int, now: float) -> None:
    async def go():
        w = await _fetch(asset, start, LABEL, start + STEP)
        if w is None:
            _retry_at[("cur", asset, start)] = time.time() + (LATE_RETRY_SEC if time.time() - start > 60
                                                               else DISCOVERY_RETRY_SEC)
            return
        if _last_start.get(asset) != start or (asset in _cur and _cur[asset].start == start):
            _release(w)
            return
        _activate(w)
    _maybe(("cur", asset, start), go, DISCOVERY_RETRY_SEC, now)


def _prefetch(asset: str, start: int, now: float) -> None:
    async def go():
        w = await _fetch(asset, start, LABEL, start + STEP)
        if w is None:
            return
        old, cur = _next.get(asset), _cur.get(asset)
        if (old is not None and old.start == start) or (cur is not None and cur.start == start):
            _release(w)
            return
        if old is not None:
            _release(old)
        _next[asset] = w
    _maybe(("next", asset, start), go, PREFETCH_RETRY_SEC, now)


def _activate(w: Win) -> None:
    _watch(w)
    storage.window_upsert(w.asset, w.start, slug=w.slug)
    _cur[w.asset] = w
    _supported.add(w.asset)
    _fails[w.asset] = 0
    stats["windows"] += 1


def _flush(w: Win) -> None:
    storage.window_upsert(w.asset, w.start, slug=w.slug, path=json.dumps(w.path, separators=(",", ":")))


def _strike(w: Win, now: float) -> None:
    if w.strike is not None or now < w.start:
        return
    s = chainlink_feed.price_after(w.asset, w.start)
    if s is None and now >= w.start + STRIKE_WAIT_SEC:
        s = chainlink_feed.price_at(w.asset, w.start)
    if s is None:
        return
    w.strike = float(s)
    stats["striked"] += 1
    storage.window_upsert(w.asset, w.start, strike=_num(s))


def on_price_rebuild(asset: str) -> None:
    """v3.3.13: историю цен монеты переписали (Chainlink ↔ биржи или новый масштаб бирж) — страйк текущих окон берём из
    новой, а уже записанный путь переводим в тот же масштаб: отрыв от страйка всегда в одних единицах."""
    w = _cur.get(asset)
    if w is None or w.strike is None or exch_feed.keeps_strike(asset, w.start):
        return
    s = chainlink_feed.price_after(asset, w.start)
    if s is None:
        s = chainlink_feed.price_at(asset, w.start)
    if s is None:                       # начала окна в новой истории нет
        if not exch_feed.anchored(asset):
            w.strike = None             # и прежний страйк не в единицах Chainlink — ⚡ в это окно не войдёт
        return
    s, k = float(s), float(s) / float(w.strike)
    if k == 1.0:
        return
    w.strike = s
    for row in w.path:
        if len(row) > 3 and row[3] is not None:
            row[3] = _num(row[3] * k)
    storage.window_upsert(asset, w.start, strike=_num(s))


def on_official(asset: str, start: int, strike: float) -> None:
    """v3.3.13: официальный страйк окна (Gamma, priceToBeat) — он же официальный итог прошлого окна: в архив пишем его,
    а не нашу оценку; прошлому окну без исхода он сразу даёт исход."""
    prev = start - STEP
    if storage.window_get(asset, start):
        storage.window_upsert(asset, start, k_twap=_num(strike))
    row = storage.window_get(asset, prev)
    if not row:
        return
    fields = {"end_twap": _num(strike)}
    k = exch_feed.official(asset, prev)
    if k is not None:
        fields["k_twap"] = _num(k)
        o = "UP" if strike >= k else "DOWN"
        if not row["outcome"] and row["early_outcome"] != o:
            fields["early_outcome"] = o
            _outcomes[(asset, prev)] = o
    storage.window_upsert(asset, prev, **fields)


chainlink_feed.add_rebuild_listener(on_price_rebuild)
exch_feed.add_official_listener(on_official)


def _sample(w: Win, now: float) -> None:
    """Точка пути 5m: [секунд до конца, ask UP, ask DOWN, цена Chainlink, ATR, bid UP, bid DOWN,
    объём ask UP, объём ask DOWN, объём bid UP, объём bid DOWN] — как у бота позднего входа."""
    _strike(w, now)
    t_left = w.end - now
    step = max(0.5, float(settings.REC_STEP_SEC))
    if settings.REC_TO_SEC <= t_left <= settings.REC_FROM_SEC and w.last_rec_t - t_left >= step - 0.5:
        bu, bus, ua, uas = book_stream.top_of_book(w.up)
        bd, bds, da, das = book_stream.top_of_book(w.down)
        price, age = chainlink_feed.latest(w.asset, now)
        if price is not None and age is not None and age > settings.CHAINLINK_MAX_AGE_SEC:
            price = None
        w.path.append([round(t_left, 1), ua, da, _num(price), _num(atr_feed.get(w.asset, now), 6),
                       bu, bd, _num(uas, 6), _num(das, 6), _num(bus, 6), _num(bds, 6)])
        w.last_rec_t = t_left
    if w.end - BOOK_WINDOW_SEC <= now < w.end:
        w.book_res, w.book_res_t = book_winner(w.up, w.down), now
    if now - w.last_flush >= FLUSH_EVERY_SEC:
        w.last_flush = now
        _flush(w)


def _close(w: Win) -> None:
    _flush(w)
    _release(w)
    _pending.append(w)


def resolve_pending(now: float | None = None) -> int:
    """Ранний исход закончившихся окон 5m: стакан последних секунд, иначе Chainlink конец vs страйк."""
    now = time.time() if now is None else now
    done = 0
    for w in list(_pending):
        if now < w.end:
            continue
        book = w.book_res if w.book_res_t >= w.end - BOOK_LAST_SEC else None
        if book and not w.early_set:
            w.early_set = True
            _outcomes[(w.asset, w.start)] = book
            storage.window_upsert(w.asset, w.start, early_outcome=book)
            done += 1
        cl_end = chainlink_feed.price_after(w.asset, w.end)
        if cl_end is None and now < w.end + EARLY_WAIT_SEC:
            continue
        _pending.remove(w)
        # Формула Polymarket: средняя Chainlink за последние 60 с окна против средней за 60 с до его старта
        k_tw = chainlink_feed.boundary_avg(w.asset, w.start)
        e_tw = chainlink_feed.boundary_avg(w.asset, w.end) if cl_end is not None else None
        off_k, off_e = exch_feed.official(w.asset, w.start), exch_feed.official(w.asset, w.end)
        k_tw, e_tw = off_k if off_k is not None else k_tw, off_e if off_e is not None else e_tw
        extra = {k: _num(v) for k, v in (("cl_end", cl_end), ("k_twap", k_tw), ("end_twap", e_tw)) if v is not None}
        exact = off_k is not None and off_e is not None
        near = (not exact and k_tw is not None and e_tw is not None
                and abs(e_tw - k_tw) / k_tw * 100 < chainlink_feed.min_gap(w.asset))   # биржи: сторону не различить
        if not w.early_set and not near and ((k_tw is not None and e_tw is not None) or (w.strike and cl_end)):
            w.early_set = True
            if k_tw is not None and e_tw is not None:
                o = "UP" if e_tw >= k_tw else "DOWN"
            else:
                o = "UP" if cl_end >= w.strike else "DOWN"
            _outcomes[(w.asset, w.start)] = o
            storage.window_upsert(w.asset, w.start, early_outcome=o, **extra)
            done += 1
        elif extra:
            storage.window_upsert(w.asset, w.start, **extra)
    stats["early"] += done
    if len(_outcomes) > 20000:
        for k in sorted(_outcomes)[:10000]:
            _outcomes.pop(k, None)
    return done


def _new_window(asset: str, start: int, now: float) -> None:
    prev = _last_start.get(asset)
    _last_start[asset] = start
    if prev is None:
        return
    cur = _cur.get(asset)
    if cur is None or cur.start != prev:
        _fails[asset] += 1
        if _fails[asset] >= UNSUPPORTED_AFTER and asset not in _supported and now >= _skip_until.get(asset, 0):
            _skip_until[asset] = now + UNSUPPORTED_SKIP_SEC
            log.info("%s: рынков 5m нет %d окон подряд — пропускаю %d ч", asset, _fails[asset],
                     UNSUPPORTED_SKIP_SEC // 3600)


def _tick5(asset: str, now: float) -> None:
    start = start5(now)
    if _last_start.get(asset) != start:
        _new_window(asset, start, now)
    if now < _skip_until.get(asset, 0):
        return
    w = _cur.get(asset)
    if w is not None and w.start != start:
        _close(w)
        _cur.pop(asset, None)
        w = None
    if w is None:
        nw = _next.get(asset)
        if nw is not None and nw.start == start:
            _activate(_next.pop(asset))
            w = _cur[asset]
        else:
            if nw is not None and nw.start < start:
                _release(_next.pop(asset))
            _open_current(asset, start, now)
    if w is not None:
        _sample(w, now)
    nxt = start + STEP
    if nxt - now <= PREFETCH_SEC:
        nw = _next.get(asset)
        if nw is None or nw.start != nxt:
            _prefetch(asset, nxt, now)
        elif nxt - now <= SUBSCRIBE_SEC:
            _watch(nw)


# ----------------------------------------------------------------- тик ----

def tick(now: float | None = None) -> None:
    now = time.time() if now is None else now
    for asset in settings.ASSETS:
        try:
            _tick5(asset, now)
        except Exception as exc:  # noqa: BLE001 — одна монета не должна валить остальные
            log.warning("windows 5m %s: %s", asset, exc)
    resolve_pending(now)


async def settle(now: float | None = None) -> int:
    """Официальные исходы закончившихся окон (Gamma), по несколько за проход."""
    now = time.time() if now is None else now
    n = 0
    for asset, start, slug in storage.windows_unresolved(int(now - SETTLE_LAG_SEC), int(now - SETTLE_MAX_AGE_SEC)):
        try:
            res = await market_discovery.get_resolution(slug)
        except Exception:  # noqa: BLE001
            res = None
        if res in ("UP", "DOWN"):
            storage.window_upsert(asset, start, outcome=res)
            _outcomes[(asset, start)] = res
            stats["official"] += 1
            n += 1
        await asyncio.sleep(REQUEST_PAUSE_SEC)
    return n


def trim(now: float | None = None) -> int:
    days = int(settings.REC_KEEP_DAYS)
    if days <= 0:
        return 0
    now = time.time() if now is None else now
    return storage.windows_trim(int(now - days * 86400))


def status_line(now: float | None = None) -> str:
    now = time.time() if now is None else now
    c = storage.windows_count(int(now) - 86400)
    cur = sum(1 for a in settings.ASSETS if current(a, now))
    return (f"🔁 Окна 5m за сутки: {c['windows']} (со страйком {c['striked']}, с исходом {c['official']}); сейчас рынков "
            f"{cur}/{len(settings.ASSETS)}")
