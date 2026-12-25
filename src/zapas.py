"""
🧮 Запас, 🪂 Просадка и 🏃 Погоня-4 (v3.3.15) — входы по «запасу»: насколько прогноз итога окна дальше от страйка, чем цена обычно
проходит за оставшееся время (в сигмах, src/volfeed.py). Цена — спот Binance прямо сейчас, как у 🏃 Погони-3.

Откуда. Разбор кошелька, за которым ходит ⛓ (24.12): он включается ровно за 61 с до конца и покупает, когда отрыв от
страйка велик против волатильности за 15 минут и час. На объём заявок не смотрит — и на архиве объём развороты не
предсказывает (за лидера стоит 100 тыс. акций и больше — развернулось 37 окон из 1222, 3%, столько же, как и без условия).

🧮 Запас (zap): за zap_from–zap_to с до конца запас ≥ zap_z (2.25), лидер стоит zap_pmin–zap_pmax — покупаем лидера.
   Архив 20.10–24.12, BTC и ETH: 984 входа, 4 разворота, +1.1% на ставку, в плюсе все 7 отрезков.
🧮 Запас-2 (zap2): то же от 2.0 — ставок вчетверо больше. На настоящем стакане 28.11–23.12 — 651 вход и 1 разворот, но до
   16.11 полоса 2.0–2.25 давала ноль. Что из этого правда сейчас — покажет тест, поэтому она отдельно.
🪂 Просадка (dip): за dip_from–dip_to с до конца запас ≥ dip_z, а лидер стоит всего dip_pmin–dip_pmax — покупаем. Это и
   самостоятельный вход, и «докупка на просадке»: если 🧮 уже в окне, а цена провалилась, запас же остался, 🪂 докупит.
   Настоящий стакан 28.11–23.12, BTC: 146 покупок, 93% выигрышей при цене 0.71; с 18.12 (новый движок биржи) — 26, 85%.
🏃 Погоня-4 (ethc4): то же до последней минуты (285–61 с до конца), только BTC. То же правило на другом времени и на двух
   независимых записях стакана: +13% на ставку, ~20–30 раз в день. На ETH, SOL и XRP — около нуля.
➕ Докупка (zaph, ставки в счёт 🧮): уже купили 🧮, 🧮-2 или 🪂, цена держится — до конца ≤ zap_add_sec с, запас ≥ zap_add_z,
   цена в коридоре 🧮 — ещё zap_add_pct % ставки 🧮. Одна на окно.
🛑 Стоп: запас ушёл в минус за {p}_stop_z — по расчёту впереди уже другая сторона: покупаем её на столько же акций (это то
   же самое, что продать свою), пока она не дороже ZAP_STOP_MAX. Исход больше не важен: теряем не всю ставку. Только в
   последние ZAP_STOP_FROM_SEC с (раньше он прибыль 🏃-4 съедал). Стоп по цене не ставим: на архиве 20 срабатываний из 21
   были зря (цена возвращалась).

Тест честный, как у 🏃-3: и вход, и докупка, и стоп — по стакану через ETHC3_TEST_DELAY_MS после сигнала.
"""
from __future__ import annotations
import asyncio
import logging
import time
from dataclasses import dataclass, field

from config import settings
from src import book_stream, chainlink_feed, exch_feed, runtime_state, storage, volfeed, windows
from src import strategies as S

log = logging.getLogger("zapas")

ZAP, ZAP2, ADD, DIP, CH4 = "zap", "zap2", "zaph", "dip", "ethc4"
BETS = (DIP, CH4, ZAP, ZAP2)     # самостоятельные входы (в этом порядке и проверяем)
ASSETS = ("btc", "eth")           # волатильность посчитана для них
ADD_AFTER_SEC = 3.0               # ➕ не раньше, чем через столько после первой покупки
STOP_LAST_SEC = 1.5               # ближе к концу стоп уже не успеет
STOP_TRIES = 6                    # ордеров подряд…
STOP_TRIES_ALL = 24               # …и всего на ставку
STOP_PAUSE_SEC = 0.3
READY_EVERY_SEC = 20.0            # «можно ли реальную» перепроверяем: участок 🏃-4 — почти всё окно, за него мог сработать лимит дня
STOP_CAPS = (0.50, 0.55, 0.60, 0.66, 0.73, 0.80, 0.88, 0.95)     # потолки готовых ордеров 🛑
ADD_PRESIGN_N = 2
KEEP_SEC = 1200


@dataclass
class Pos:
    """Купленная ставка текущего окна — для ➕ и 🛑."""
    p: str
    dry: bool
    asset: str
    start: int
    end: int
    side: str
    token: str
    opp: str
    shares: float
    price: float
    row_id: int
    ts: float
    closed: bool = False
    busy: bool = False
    tries: int = 0
    h_usdc: float = 0.0
    h_shares: float = 0.0
    note: str = field(default="")


_pos: dict[tuple, list[Pos]] = {}            # (монета, старт) -> ставки окна
_live_done: set = set()                      # (стратегия, монета, старт) — реальный вход в этом окне уже был
_add_done: set = set()                       # (монета, старт, тест?) — ➕ в этом окне уже была
_seen: set = set()                           # (монета, старт) — ставки окна подняли из базы (после рестарта)
_ready: dict = {}                            # (стратегия, монета, старт) -> когда проверяли, можно ли реальную
_usdc: dict = {}                             # (стратегия, монета, старт) -> сумма реального ордера окна (под неё — готовые)


def reset() -> None:
    for x in (_pos, _live_done, _add_done, _seen, _usdc, _ready):
        x.clear()


def _now() -> float:
    return S._clock()


def _rs(key: str):
    return runtime_state.get(key)


def zone(p: str) -> tuple[float, float]:
    """Участок входа, секунд до конца: (с, по)."""
    if p == ADD:
        return float(_rs("zap_add_sec")), float(_rs("zap_to"))
    return float(_rs(f"{p}_from")), float(_rs(f"{p}_to"))


def need(p: str) -> float:
    """Какой нужен запас."""
    return float(_rs("zap_add_z" if p == ADD else f"{p}_z"))


def stop_level(p: str) -> float | None:
    """При каком запасе (в нашу сторону) срабатывает 🛑; None — стоп выключен."""
    q = ZAP if p == ADD else p
    return float(_rs(f"{q}_stop_z")) if _rs(f"{q}_stop") else None


# ------------------------------------------------------------- расчёт ----

def side_margin(asset: str, start: int, end: int, now: float, side: str) -> tuple[float | None, str]:
    """Запас в сторону side — для фильтра ⚡ (v3.3.16)."""
    st, why = state(asset, start, end, now)
    if st is None:
        return None, why
    return (st["z"] if side == "UP" else -st["z"]), ""


def state(asset: str, start: int, end: int, now: float) -> tuple[dict | None, str]:
    """Прогноз итога и запас прямо сейчас: k — страйк, proj — прогноз итоговой средней, z — запас со знаком (плюс — UP)."""
    st, why = S.quick_state(asset, start, end, now)
    if st is None:
        return None, why
    gap = (st["proj"] / st["k"] - 1) * 100
    end_in = end - chainlink_feed.TWAP_SHIFT_SEC - exch_feed.lag(asset) - now
    z = volfeed.margin(asset, gap, end_in, now)
    if z is None:
        return None, f"копится час цен Binance ({volfeed.minutes(asset, now)} из 60 мин)"
    return dict(k=st["k"], proj=st["proj"], price_now=st["price_now"], gap=gap, z=z,
                side="UP" if gap > 0 else "DOWN"), ""


def check(p: str, w, now: float, st: dict | None, why: str, side: str | None = None) -> tuple[bool, dict]:
    """Входим ли сейчас: (да?, подробности). side — только эта сторона (повтор ордера, докупка)."""
    _hi, lo = zone(p)
    info = {"t_left": w.end - now, "t_min": lo}
    if st is None:
        return False, dict(info, why=why)
    side = side or st["side"]
    z = st["z"] if side == "UP" else -st["z"]
    token = w.up if side == "UP" else w.down
    info.update(side=side, token=token, price_now=st["price_now"], strike=round(st["k"], 8), dist_pct=st["gap"], z=z)
    if side != st["side"]:
        return False, dict(info, why="лидер сменился")
    if abs(st["gap"]) < settings.ZAP_MIN_GAP_PCT - 1e-12:
        return False, dict(info, why=f"ближе {settings.ZAP_MIN_GAP_PCT:g}% к страйку")
    zr = need(p)
    if z < zr - 1e-9:
        return False, dict(info, why=f"запас меньше {zr:g}")
    ask, bad = S._ask(token, S.BOOK_MAX_AGE_MS)
    info["ask"] = ask
    if ask is None:
        return False, dict(info, why=bad)
    if book_stream.behind_ms(token) > settings.ETHC3_MAX_LAG_MS:
        return False, dict(info, why=f"лента биржи отстаёт больше {settings.ETHC3_MAX_LAG_MS / 1000:g} с")
    pmin, pmax = S.price_range(p)
    if ask > pmax + 1e-9:
        return False, dict(info, why=f"лидер дороже {pmax:.2f}")
    if ask < pmin - 1e-9:
        return False, dict(info, why=f"лидер дешевле {pmin:.2f}")
    info["note"] = f"запас {z:.2f} (нужно ≥{zr:g}), отрыв {st['gap']:+.3f}%, лидер по {ask:.2f}"
    return True, info


def recheck(p: str, w, now: float, side: str | None) -> tuple[bool, dict]:
    """Повтор ордера (S._reeval): условие ещё держится?"""
    if any(q.p == p and q.closed for q in _pos.get((w.asset, w.start), ())):
        return False, {"t_left": w.end - now, "t_min": zone(p)[1], "side": side, "why": "сработал стоп"}
    st, why = state(w.asset, w.start, w.end, now)
    return check(p, w, now, st, why, side=side)


# --------------------------------------------------------------- вход ----

def _base(p: str, w, info: dict, now: float) -> dict:
    return dict(ts=int(now), strategy=p, asset=w.asset, tf="5m", start_ts=w.start, end_ts=w.end, slug=w.slug,
                side=info["side"], token_id=info["token"], t_left=round(info["t_left"], 1),
                price_now=info.get("price_now"), strike=info.get("strike"), dist_pct=round(info["dist_pct"], 4),
                ask=info["ask"], z=round(info["z"], 3))


def usdc_for(p: str, cap: float) -> float:
    """Сумма ордера; у ➕ — доля ставки 🧮."""
    if p != ADD:
        return S.order_usdc(p, cap)
    return max(round(S.stake(ZAP) * float(_rs("zap_add_pct")) / 100.0, 2), round(S.MIN_ORDER_SHARES * cap + 0.01, 2))


def freeze(p: str, asset: str, start: int, cap: float) -> float:
    """Сумма реального ордера на это окно: считаем один раз, под неё и подписываем заранее."""
    key = (p, asset, start)
    if key not in _usdc:
        _usdc[key] = usdc_for(p, cap)
    return _usdc[key]


def frozen(p: str, asset: str, start: int, cap: float) -> float:
    """Какой она будет у соседней стратегии (пул готовых ордеров общий при той же сумме и потолке)."""
    if round(S.live_cap(p), 2) != cap:
        return -1.0
    return _usdc.get((p, asset, start)) or usdc_for(p, cap)


def stop_orders(shares: float) -> list[tuple[float, float]]:
    """Лесенка готовых ордеров 🛑 на другую сторону: [(потолок, USDC)] — на каждом потолке хватает на shares акций."""
    return [(c, max(round(shares * c, 2), round(S.MIN_ORDER_SHARES * c + 0.01, 2), 1.0))
            for c in STOP_CAPS if c <= settings.ZAP_STOP_MAX + 1e-9]


async def _presign_exit(q: Pos) -> None:
    """После реальной покупки: заранее подписать ➕ (тот же токен) и 🛑 (другая сторона)."""
    from src import presign
    if not settings.ETHC_PRESIGN or not presign.status["enabled"]:
        return
    if stop_level(q.p) is not None:
        for cap, usdc in stop_orders(q.shares):
            await S._presign_job([q.opp], cap, usdc, 1, q.end)
    if q.p != ADD and float(_rs("zap_add_pct") or 0) > 0 and S.live(ZAP) and q.asset in S.coins(ZAP) \
            and q.end - _now() > zone(ADD)[1] + ADD_AFTER_SEC:
        cap = round(S.price_range(ADD)[1], 2)
        await S._presign_job([q.token], cap, freeze(ADD, q.asset, q.start, cap), ADD_PRESIGN_N, q.end)


def _opened(p: str, dry: bool, w, side: str, token: str, row_id: int | None) -> None:
    """Ставка записана: купилось — следим за ней (➕, 🛑)."""
    row = storage.trade_get(row_id) if row_id else None
    if not row or not S._is_buy(row) or not row.get("shares"):
        return
    q = Pos(p, dry, w.asset, w.start, w.end, side, token, w.down if token == w.up else w.up, float(row["shares"]),
            float(row["price"]), int(row_id), _now())
    _pos.setdefault((w.asset, w.start), []).append(q)
    if not dry:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return
        S._spawn(_presign_exit(q))


def _enter_test(p: str, w, info: dict, now: float) -> None:
    token, cap = info["token"], round(S.price_range(p)[1], 2)
    usdc = usdc_for(p, cap)
    base = _base(p, w, info, now)
    ctx = {"t0": time.monotonic(), "att": None, "book": S._book_now(token)}
    try:
        asyncio.get_running_loop()
    except RuntimeError:                     # вне цикла событий (разбор, синхронные тесты) — без ожидания и повторов
        price, spent = S.dry_fill(token, cap, usdc)
        _opened(p, True, w, info["side"], token, S._sim_log(base, info, w.asset, "5m", price, spent, 1, ""))
        return
    S._spawn(S._quick_path(ctx, token))
    S._spawn(_test_flow(p, w, info, base, cap, usdc, now, ctx))


async def _test_flow(p: str, w, info: dict, base: dict, cap: float, usdc: float, now: float, ctx: dict) -> None:
    tid = await S._enter_sim(p, w.asset, "5m", w.start, info, base, cap, usdc, now, ctx)
    _opened(p, True, w, info["side"], info["token"], tid)


def _enter_real(p: str, w, info: dict, now: float) -> None:
    cap = round(S.price_range(p)[1], 2)
    S._spawn(_live_flow(p, w, info, _base(p, w, info, now), cap, freeze(p, w.asset, w.start, cap), now))


async def _live_flow(p: str, w, info: dict, base: dict, cap: float, usdc: float, now: float) -> None:
    tid = await S._enter_live(p, w.asset, "5m", w.start, w.end, info, base, cap, usdc, now)
    _opened(p, False, w, info["side"], info["token"], tid)


# ------------------------------------------------------ докупка «держится» ----

def _adds(w, now: float, st: dict | None, why: str) -> bool:
    """➕ по ставкам этого окна. → ждём ли ещё условия."""
    if float(_rs("zap_add_pct") or 0) <= 0 or not S.on(ZAP) or w.asset not in S.coins(ZAP):
        return False
    hi, lo = zone(ADD)
    t_left = w.end - now
    if t_left < lo - 1e-9:
        return False
    waiting = False
    for dry in (True, False):
        key = (w.asset, w.start, dry)
        if key in _add_done or (not dry and not S.live(ZAP)):
            continue
        pos = next((q for q in _pos.get((w.asset, w.start), ()) if q.dry == dry and q.p in BETS and not q.closed
                    and not q.busy), None)
        if pos is None:
            continue
        waiting = True
        if t_left > hi + 1e-9 or now - pos.ts < ADD_AFTER_SEC:
            continue
        ok, info = check(ADD, w, now, st, why, side=pos.side)
        if not ok:
            continue
        _add_done.add(key)
        if storage.trade_exists(ADD, w.asset, w.start, dry_run=dry) or (not dry and S.live_blocked(now) is not None):
            continue
        (_enter_test if dry else _enter_real)(ADD, w, info, now)
    return waiting


# --------------------------------------------------------------- стоп ----

def _stops(w, now: float, st: dict | None) -> bool:
    """🛑 по ставкам этого окна. → есть ли за чем следить."""
    left = [q for q in _pos.get((w.asset, w.start), ()) if not q.closed and stop_level(q.p) is not None]
    if not left or w.end - now < STOP_LAST_SEC:
        return False
    if st is None or w.end - now > settings.ZAP_STOP_FROM_SEC + 1e-9:
        return True
    for q in left:
        z = st["z"] if q.side == "UP" else -st["z"]
        if q.busy or q.tries >= STOP_TRIES_ALL or z >= stop_level(q.p) - 1e-9:
            continue
        q.busy = True
        try:
            asyncio.get_running_loop()
        except RuntimeError:                 # синхронные тесты
            q.tries += 1
            _stop_once_dry(q)
            _stop_done(q, z, 0.0)
            continue
        S._spawn(_stop_flow(q, z))
    return True


def _need_shares(q: Pos) -> float:
    return max(0.0, q.shares - q.h_shares)


def fill_shares(token: str, cap: float, shares: float) -> tuple[float, float]:
    """(USDC, акций) — сколько стоит купить shares акций по уровням asks не дороже cap."""
    usd = got = 0.0
    for price, size in sorted(((book_stream.get_book(token) or {}).get("asks") or {}).items()):
        if price > cap + 1e-9 or got >= shares - 1e-9:
            break
        take = min(float(size), shares - got)
        got += take
        usd += take * float(price)
    return usd, got


def _stop_once_dry(q: Pos) -> None:
    if S.lag_why(q.opp):
        return
    usd, got = fill_shares(q.opp, settings.ZAP_STOP_MAX, _need_shares(q))
    q.h_usdc += usd
    q.h_shares += got


async def _stop_once_real(q: Pos) -> str:
    """Один реальный FAK на другую сторону — готовый (подписан сразу после покупки), если есть. → причина, если не
    купилось."""
    from src import polymarket_client
    ask = book_stream.best_ask(q.opp)
    if ask is None:
        return "нет стакана другой стороны"
    caps = [c for c, _u in stop_orders(1.0) if c >= float(ask) + 0.01 - 1e-9] or [
        c for c, _u in stop_orders(1.0) if c >= float(ask) - 1e-9]
    if not caps:
        return f"другая сторона уже дороже {settings.ZAP_STOP_MAX:.2f}"
    cap = caps[0]
    want = dict(stop_orders(_need_shares(q)))[cap]
    meta = {"path": ""}
    t0 = time.monotonic()
    before = S._book_now(q.opp)
    got, err = None, ""
    try:
        resp, sent = await S._lock_send(q.opp, cap, want, meta, use_presign=settings.ETHC_PRESIGN)
        got = S._parse_buy(resp, sent, cap, meta)
    except Exception as exc:  # noqa: BLE001
        err = f"{exc}"[:120]
        if not polymarket_client.is_no_fill_error(exc):
            log.warning("🛑 стоп %s: %s", q.asset, exc)
    S._att_log(ts=_now(), try_no=q.tries, mode="live", path=meta["path"] or "?", strategy="stop", asset=q.asset,
               start_ts=q.start, side="DOWN" if q.side == "UP" else "UP", t_left=round(q.end - _now(), 3), ask=float(ask),
               cap=cap, usdc=want, latency_ms=round((time.monotonic() - t0) * 1000, 1),
               status="FILLED" if got else ("ERROR" if err else "NOFILL"), error=(err or meta.get("nofill") or "")[:200] or None,
               filled_usdc=round(got[0], 4) if got else 0.0, filled_shares=round(got[1], 4) if got else 0.0,
               fill_price=round(got[0] / got[1], 4) if got and got[1] else None, **before)
    if not got:
        return err or "не исполнился"
    q.h_usdc += got[0]
    q.h_shares += got[1]
    return ""


async def _stop_flow(q: Pos, z: float) -> None:
    """Другая сторона на столько же акций: до STOP_TRIES ордеров, пока расчёт за неё и окно не кончилось."""
    t0 = time.monotonic()
    level = stop_level(q.p)
    last = ""
    delay = max(0.0, float(settings.ETHC3_TEST_DELAY_MS) / 1000.0)
    try:
        for i in range(STOP_TRIES):
            if i:
                await asyncio.sleep(STOP_PAUSE_SEC)
                st, _why = state(q.asset, q.start, q.end, _now())
                if st is None or level is None or (st["z"] if q.side == "UP" else -st["z"]) >= level:
                    last = last or "запас вернулся"
                    break
            if q.end - _now() < 0.5:
                break
            q.tries += 1
            if q.dry:
                await asyncio.sleep(delay)
                _stop_once_dry(q)
            else:
                last = await _stop_once_real(q)
            if _need_shares(q) < max(1.0, 0.05 * q.shares):
                break
    finally:
        _stop_done(q, z, (time.monotonic() - t0) * 1000, last)
    if q.closed and not q.dry:
        await S.notify(_stop_text(q, z))
        S._spawn(S.refresh_bank(force=True))


def _stop_done(q: Pos, z: float, ms: float, last: str = "") -> None:
    """Итог стопа — в строку ставки (hedge_*). Не купилось ничего — ставка остаётся, условие проверим снова."""
    q.busy = False
    row = storage.trade_get(q.row_id) or {}
    if q.h_shares <= 0:
        if q.tries and not q.note:                    # в строку ставки — один раз
            q.note = (f"🛑 стоп (запас {z:+.2f}) не купился: "
                      f"{last or 'другая сторона дороже ' + format(settings.ZAP_STOP_MAX, '.2f')}")
            storage.trade_update(q.row_id, note=((row.get("note") or "") + "; " + q.note)[:300])
        return
    q.closed = True
    price = round(q.h_usdc / q.h_shares, 4)
    text = (f"🛑 стоп: запас {z:+.2f} за {max(0.0, q.end - _now()):.0f} с до конца — "
            f"{'DOWN' if q.side == 'UP' else 'UP'} {q.h_shares:.1f} акц. по {price:.3f}, {ms:.0f} мс")
    storage.trade_update(q.row_id, hedge_usdc=round(q.h_usdc, 2), hedge_shares=round(q.h_shares, 4), hedge_price=price,
                         hedge_fee=S.fee_for(q.asset, "5m", q.h_usdc, price),
                         hedge_t_left=round(q.end - _now(), 2),
                         note=((row.get("note") or "") + "; " + text)[:300])


def _stop_text(q: Pos, z: float) -> str:
    price = q.h_usdc / q.h_shares
    back = max(0.0, min(q.shares, q.h_shares) - q.h_usdc)
    return (f"🛑 {S.META[q.p]['short']} {q.asset.upper()}: запас ушёл в минус ({z:+.2f}) — купил другую сторону "
            f"{q.h_shares:.1f} акц. по {price:.3f}. Из ${q.shares * q.price:.2f} вернётся ≈${back:.2f}, исход больше не важен.")


# ---------------------------------------------------------------- тик ----

def _restore(w, now: float) -> None:
    """После рестарта посреди окна: ставки этого окна — из базы (➕ и 🛑 работают дальше)."""
    key = (w.asset, w.start)
    if key in _seen:
        return
    _seen.add(key)
    if key in _pos:
        return
    for t in storage.trades_since(int(w.start) - 1):
        if t["strategy"] in BETS + (ADD,) and t["asset"] == w.asset and t["start_ts"] == w.start and not t["outcome"]:
            _opened(t["strategy"], bool(t["dry_run"]), w, t["side"], t["token_id"], t["id"])
            if t.get("hedge_shares") and _pos.get(key):
                _pos[key][-1].closed = True
            if t["strategy"] == ADD:
                _add_done.add((w.asset, w.start, bool(t["dry_run"])))


def _trim(now: float) -> None:
    old = now - KEEP_SEC
    for k in [k for k in _pos if k[1] < old]:
        _pos.pop(k, None)
    for s, i in ((_live_done, 2), (_add_done, 1), (_seen, 1)):
        for k in [k for k in s if k[i] < old]:
            s.discard(k)
    for d in (_usdc, _ready):
        for k in [k for k in d if k[2] < old]:
            d.pop(k, None)


def tick(now: float | None = None) -> float:
    """🧮, 🧮-2, 🪂, ➕ и 🛑 в быстром цикле: на участке — каждые ETHC_POLL_MS мс, по изменению стакана и цены Binance.
    Возвращает, через сколько секунд проверить снова."""
    now = _now() if now is None else now
    codes = [p for p in BETS if S.on(p)]
    tokens: set = set()
    coins: set = set()
    nxt = 1.0
    cfg = S._fast_cfg(ZAP)
    poll = max(0.02, cfg["poll_ms"] / 1000.0)
    lead = max(cfg["lead"], settings.LOCK_WARM_SEC, 5)
    if len(_seen) > 50:
        _trim(now)
    for asset in ASSETS:
        use = [p for p in codes if asset in S.coins(p)]
        w = windows.current(asset, now)
        if w is None or not (use or _pos.get((asset, w.start))):
            continue
        t_left = w.end - now
        top = max([zone(p)[0] for p in use] or [0.0])
        if _pos.get((asset, w.start)):                        # ставка есть — 🛑 следит до конца, даже если всё выключили
            top = max(top, t_left)
        if t_left > top + lead:
            nxt = min(nxt, max(poll, t_left - top - lead))
            continue
        _restore(w, now)
        for p in use:
            if S.live(p):
                key = (p, asset, w.start)
                if now - _ready.get(key, 0.0) >= READY_EVERY_SEC:
                    _ready[key] = now
                    S._live_ok.pop(key, None)
            S._fast_prep(p, w, t_left, zone(p)[0], now)
        if t_left > top + 1e-9:
            nxt = min(nxt, max(poll, t_left - top))
            continue
        if t_left < 0:
            continue
        st, why = None, ""
        ready = False
        active = False
        for p in use:
            hi, lo = zone(p)
            key = (p, asset, w.start)
            if t_left > hi + 1e-9:
                active = True
                continue
            if t_left < lo - 1e-9:
                if not S._check_done(key):
                    S._passed(key)
                continue
            test = not S._check_done(key)
            real = (S.live(p) and key not in _live_done and S.live_coin_ok(p, asset) and S._live_ready(w, now, p))
            if not test and not real:
                continue
            if not ready:
                st, why = state(asset, w.start, w.end, now)
                ready = True
            ok, info = check(p, w, now, st, why)
            if ok and real:                                   # реальный ордер — первым
                _live_done.add(key)
                _enter_real(p, w, info, now)
            if ok and test:
                S._done[key] = True
                if S.live(p) and not real and key not in _live_done and S.live_coin_ok(p, asset):
                    S._live_note[p].update(why=S.live_blocked(now) or "в этом окне реальная ставка уже была", ts=now)
                _enter_test(p, w, info, now)
            elif test:
                S._why_last[key] = info["why"]
            active = True
        if _pos.get((asset, w.start)):
            if not ready:
                st, why = state(asset, w.start, w.end, now)
            stops = _stops(w, now, st)
            active = _adds(w, now, st, why) or stops or active
        if active:
            tokens.update((w.up, w.down))
            coins.add(asset)
            nxt = min(nxt, poll)
    S._set_zone("zap", tokens)
    S._zap_zone.clear()
    S._zap_zone.update(coins)
    return nxt


# ------------------------------------------------------------- экраны ----

def stop_text(p: str) -> str:
    z = stop_level(p)
    return "нет" if z is None else (f"запас {z:g} (в последние {settings.ZAP_STOP_FROM_SEC} с) — купить другую сторону на "
                                    "столько же акций")


def add_text() -> str:
    pct = float(_rs("zap_add_pct") or 0)
    return ("нет" if pct <= 0 else f"{pct:g}% ставки: уже купили, до конца ≤{_rs('zap_add_sec')} с, запас ≥"
                                   f"{_rs('zap_add_z'):g}, цена ещё {_rs('zap_pmin'):.2f}–{_rs('zap_pmax'):.2f}")


def rule_text(p: str) -> str:
    hi, lo = zone(p)
    pmin, pmax = S.price_range(p)
    return (f"за {hi:g}–{lo:g} с до конца запас ≥{need(p):g}, а лидер стоит {pmin:.2f}–{pmax:.2f} → покупаем лидера; одна "
            "ставка на окно. Запас — во сколько раз отрыв от страйка больше обычного хода цены за оставшееся время"
            + (f"; ➕ докупка: {add_text()}" if p == ZAP else "") + f"; 🛑 стоп: {stop_text(p)}")


def _rows(p: str, since_ts: float = 0, until_ts: float | None = None) -> list[dict]:
    return [t for t in storage.trades_since(int(since_ts), p) if until_ts is None or t["ts"] < until_ts]


def lines(p: str, since_ts: float = 0, until_ts: float | None = None) -> list[str]:
    """Сводка для экрана и статистики: ➕, 🛑, сколько раз не успел, реальные ордера."""
    rows = _rows(p, since_ts, until_ts)
    out = []
    if p == ZAP:
        for dry, name in ((1, "тест"), (0, "реал")):
            add = [t for t in rows if t["strategy"] == ADD and t["dry_run"] == dry]
            if any(S._is_buy(t) for t in add):
                out.append(S.stats_line(f"➕ Докупки ({name})", S._stats(add)))
    for dry, name in ((1, "тест"), (0, "реал")):
        st = [t for t in rows if t["dry_run"] == dry and (t.get("hedge_shares") or 0) > 0 and t["outcome"]]
        if st:
            good = sum(1 for t in st if t["outcome"] != t["side"])
            saved = sum((t.get("hedge_shares") or 0) - (t.get("hedge_usdc") or 0) - (t.get("hedge_fee") or 0) for t in st
                        if t["outcome"] != t["side"])
            cost = sum((t.get("hedge_usdc") or 0) + (t.get("hedge_fee") or 0) for t in st if t["outcome"] == t["side"])
            out.append(f"🛑 Стопов ({name}): {len(st)}, по делу {good} (вернули ${saved:.2f}), зря {len(st) - good} "
                       f"(стоили ${cost:.2f})")
    out += S.quick_lines(since_ts, until_ts, p)
    out += S._attempt_lines(p, since_ts, until_ts, dry=False)
    return out


def now_lines(p: str, now: float | None = None) -> list[str]:
    """Что видно прямо сейчас по каждой монете."""
    now = time.time() if now is None else now
    hi, _lo = zone(p)
    out = []
    for asset in S.coins(p):
        w = windows.current(asset, now)
        if w is None:
            out.append(f"Сейчас {asset.upper()}: окна нет")
            continue
        st, why = state(asset, w.start, w.end, now)
        head = f"Сейчас {asset.upper()}: до конца {S.mmss(w.end - now)}"
        if st is None:
            out.append(f"{head} — {why}")
            continue
        ask = book_stream.best_ask(w.up if st["side"] == "UP" else w.down)
        out.append(f"{head}, лидер {st['side']}, запас {abs(st['z']):.1f} (нужно ≥{need(p):g})"
                   + (f", цена {float(ask):.2f}" if ask is not None else ", продавцов нет")
                   + (f"; участок — с {S.mmss(hi)}" if w.end - now > hi else ""))
    return out + [volfeed.line(now)]
