"""
🛡 Защита 👣 Следа: вход частями и быстрый хедж (число ставок не меняется).

Разбор 11.12 (152 тест-ставки 👣 и 174 входа архива HF, BTC 5m/15m, каждые 0.2 с): оба проигрыша по −$80 — вход за
~60 с до конца, то есть ДО начала 60-секундной средней, по которой Polymarket решает исход; цена на биржах развернулась
через 3–7 с после входа. Стоп «продать на половине» на этих данных хуже, чем без него: в последнюю минуту цена Polymarket
скачет, и выигрыши тоже проваливаются ниже половины (один — до 0.21 и всё равно выиграл), а у проигрыша к этому моменту
уже −55…−60%. Помогают:

  🪜 Частями (вкл. для теста и реальных) — сигнал за ≥follow_split_from с до конца: сразу follow_split_first % ставки,
     остаток — через follow_split_wait с, если цена ещё в коридоре 👣 и лидер по формуле тот же. Быстрый разворот стоит
     25% ставки, а не 100%. Прогон этого кода по записи: 👣 +2.20 → +2.74 на $1 ставки (минусы −2.00 → −0.50), архив
     HF +2.03 → +2.87 (−4.01 → −1.75); архив 5m за 2 суток с шагом 2 с — BTC 0.00 → +2.59, все 7 монет −17.9 → −6.0.
     Реальные 10–11.12: +$1.64 → +$84.90, минусы −$158.78 → −$39.69.
  🛡 Хедж (по умолчанию только в тест-ставках — копим статистику) — быстрые цены бирж (Binance спот + Coinbase,
     src/fastfeed.py) опережают Chainlink и стакан Polymarket на 1–2 с. Каждые FOLLOW_WATCH_MS бот пересчитывает прогноз
     итоговой средней (набранная часть средней Chainlink за последние 60 с + текущая цена бирж, поправленная на их
     средний разрыв с Chainlink за FOLLOW_BASIS_SEC с) и запас до цены старта в «сигмах» оставшегося разброса средней
     (σ — по Chainlink за 5 мин). Запас < follow_hedge_z, а другая сторона ещё стоит ≤ follow_hedge_max — покупаем её
     на столько же акций (не меньше чем на $1): проигрыш превращается в ~0, ложная тревога стоит ≤5¢ на акцию. На
     архиве HF с частями +2.87 → +3.59, но на 👣 +2.74 → +2.62: польза держится на 1–2 спасённых проигрышах, поэтому
     в реальные — только когда тест покажет («🛡 Хедж (тест): спас … / зря …» на экране 👣).

Тест (🧪) и реальные (🔴) ведутся раздельно: у каждой ставки своя «позиция» в памяти, остаток и хедж — по своему
режиму (тест — по живому стакану, реальные — FAK-ордерами). Всё пишется в ту же строку trades (plan_rest, part2_*,
hedge_*); итог ставки считается вместе с хеджем.
"""
from __future__ import annotations
import asyncio
import logging
import math
import time
from collections import deque
from dataclasses import dataclass

from config import settings
from src import book_stream, chainlink_feed, fastfeed, runtime_state, storage
from src import strategies as S

log = logging.getLogger("follow_guard")

FAST_ASSETS = ("btc",)            # быстрые цены бирж есть только по BTC
FAST_SOURCES = ("bin", "cb")      # Binance спот + Coinbase (фьючерсы — со своим разрывом к споту, не берём)
FAST_MAX_AGE_MS = 3000
BASIS_MIN_POINTS = 10
SIGMA_LOOK_SEC = 300
SIGMA_STEP_SEC = 2.0
SIGMA_DEFAULT = 0.00008           # 0.008% на √с — медиана BTC 10–11.12
SIGMA_LIMITS = (0.00002, 0.0005)
SIGMA_CACHE_SEC = 5.0
HEDGE_MAX_TRIES = 3
MIN_HEDGE_USDC = 1.0
NOTE_MAX = 700


@dataclass
class Pos:
    dry: bool
    row_id: int
    strategy: str
    asset: str
    tf: str
    start: int
    end: int
    side: str
    token: str
    opp: str
    k: float | None
    shares: float
    spent: float
    fee: float
    rest: float = 0.0              # $ отложено на остаток
    due: float | None = None       # когда докупать остаток
    hedged: bool = False
    busy: bool = False             # реальный ордер в пути
    hedge_tries: int = 0
    alarm_ts: float | None = None  # когда впервые сработала тревога
    last_z: float | None = None


_pos: dict[tuple, Pos] = {}
_basis: dict[str, deque] = {s: deque() for s in FAST_SOURCES}
_sigma: dict[str, tuple[float, float]] = {}


def reset() -> None:
    _pos.clear()
    for dq in _basis.values():
        dq.clear()
    _sigma.clear()


def _rs(key: str):
    return runtime_state.get(key)


def positions() -> list[Pos]:
    return list(_pos.values())


# ------------------------------------------------------------ частями ----

def plan(usdc: float, cap: float, t_left: float) -> tuple[float, float]:
    """(сколько $ купить сразу, сколько отложить на остаток). Без деления — (usdc, 0): сигнал позже порога, деление
    выключено или части вышли бы меньше 5 акций (такой ордер биржа не берёт)."""
    if not _rs("follow_split") or t_left < float(_rs("follow_split_from")):
        return usdc, 0.0
    min_part = round(S.MIN_ORDER_SHARES * cap + 0.01, 2)
    first = max(round(usdc * float(_rs("follow_split_first")) / 100.0, 2), min_part, S.MIN_TRADE_USDC)
    rest = round(usdc - first, 2)
    if rest < min_part:
        return usdc, 0.0
    return first, rest


def track(*, dry: bool, row_id: int, strategy: str, asset: str, tf: str, start: int, end: int, side: str, token: str,
          opp: str | None, k: float | None, shares: float, spent: float, fee: float, rest: float, now: float) -> Pos | None:
    """Взять ставку под защиту (после того как первая часть куплена)."""
    if not opp:
        return None
    pos = Pos(dry, row_id, strategy, asset, tf, start, end, side, token, opp, k, shares, spent, fee, rest=rest,
              due=(now + float(_rs("follow_split_wait"))) if rest > 0 else None)
    _pos[(dry, strategy, asset, start)] = pos
    return pos


# ---------------------------------------------------- быстрая оценка ----

def sample(now: float) -> None:
    """Разрыв «биржа − Chainlink» по каждой бирже — для пересчёта быстрой цены в «будущий Chainlink»."""
    cl, age = chainlink_feed.latest("btc", now)
    fresh = cl is not None and age is not None and age <= settings.LOCK_CL_MAX_AGE_SEC
    for src in FAST_SOURCES:
        dq = _basis[src]
        m = fastfeed.mid(src, FAST_MAX_AGE_MS) if fresh else None
        if m is not None:
            dq.append((now, m - float(cl)))
        while dq and dq[0][0] < now - float(settings.FOLLOW_BASIS_SEC):
            dq.popleft()


def fast_now(asset: str, now: float) -> float | None:
    """Текущая цена по быстрым биржам в «шкале Chainlink» (среднее по Binance и Coinbase) или None."""
    if asset not in FAST_ASSETS:
        return None
    ests = []
    for src in FAST_SOURCES:
        m = fastfeed.mid(src, FAST_MAX_AGE_MS)
        dq = _basis[src]
        if m is None or len(dq) < BASIS_MIN_POINTS:
            continue
        ests.append(m - sum(d for _t, d in dq) / len(dq))
    return sum(ests) / len(ests) if ests else None


def sigma(asset: str, now: float) -> float:
    """σ цены Chainlink на √секунду: 2-секундные приращения за последние 5 мин (мало точек — SIGMA_DEFAULT)."""
    c = _sigma.get(asset)
    if c and now - c[0] < SIGMA_CACHE_SEC:
        return c[1]
    ts, vs = chainlink_feed.points(asset, now - SIGMA_LOOK_SEC, now)
    val = SIGMA_DEFAULT
    if len(ts) >= 30:
        s2 = dt = 0.0
        j, prev, g = 0, None, ts[0]
        while g <= now:
            while j + 1 < len(ts) and ts[j + 1] <= g:
                j += 1
            v = vs[j]
            if prev and v > 0:
                r = math.log(v / prev)
                s2 += r * r
                dt += SIGMA_STEP_SEC
            prev = v
            g += SIGMA_STEP_SEC
        if dt > 0 and s2 > 0:
            val = min(SIGMA_LIMITS[1], max(SIGMA_LIMITS[0], math.sqrt(s2 / dt)))
    _sigma[asset] = (now, val)
    return val


def sigma_f(sig: float, t_left: float, span: float = 60.0) -> float:
    """Разброс итоговой средней (за последние span с окна) относительно текущей цены, в долях цены. До начала средней —
    весь остаток до неё плюс span/3; внутри — только недобранная часть (её вес t/span)."""
    if t_left >= span:
        return sig * math.sqrt(t_left - span + span / 3)
    t = max(0.0, t_left)
    return sig * (t / span) * math.sqrt(t / 3)


def z_fast(pos: Pos, now: float) -> tuple[float | None, str]:
    """(запас прогноза итоговой средней до цены старта в σ — в нашу сторону, откуда цена). None — считать не по чему."""
    if pos.k is None:
        return None, "нет цены старта"
    est, src = fast_now(pos.asset, now), "биржи"
    if est is None:
        cl, age = chainlink_feed.latest(pos.asset, now)
        if cl is None or age is None or age > settings.LOCK_CL_MAX_AGE_SEC:
            return None, "нет свежих цен"
        est, src = float(cl), "Chainlink"
    t_left = pos.end - now
    span = chainlink_feed.TWAP_SEC
    proj = est
    if t_left < span:
        a = pos.end - span
        part = chainlink_feed.twap(pos.asset, a, now) if now - a >= 1.0 else None
        if part is not None:
            w = (span - t_left) / span
            proj = w * part + (1 - w) * est
    margin = (proj - pos.k) if pos.side == "UP" else (pos.k - proj)
    sf = sigma_f(sigma(pos.asset, now), t_left) * pos.k
    if sf <= 0:
        return None, src
    return margin / sf, src


# ------------------------------------------------------------ запись ----

def _append(pos: Pos, fields: dict, text: str) -> None:
    row = storage.trade_get(pos.row_id)
    note = ((row or {}).get("note") or "")
    note = (note + "; " if note else "") + text
    storage.trade_update(pos.row_id, **fields, note=note[:NOTE_MAX])


def _fresh_ask(token: str) -> float | None:
    if not book_stream.is_fresh(token, S.BOOK_MAX_AGE_MS):
        return None
    a = book_stream.best_ask(token)
    return float(a) if a is not None else None


def _other(side: str) -> str:
    return "DOWN" if side == "UP" else "UP"


def _record_hedge(pos: Pos, price: float, spent: float, shares: float, now: float, z: float, src: str,
                  lat_ms: float | None = None) -> str:
    pos.hedged = True
    fee = S.fee_for(pos.asset, pos.tf, spent, price)
    t_left = pos.end - now
    text = (f"🛡 хедж: {_other(pos.side)} {shares:.1f} акц. по {price:.3f} (${spent:.2f}) за {t_left:.1f} с — запас "
            f"по быстрой цене ({src}) {z:.2f}σ" + (f", {lat_ms:.0f} мс" if lat_ms is not None else ""))
    _append(pos, dict(hedge_usdc=round(spent, 2), hedge_shares=round(shares, 4), hedge_price=round(price, 4),
                      hedge_fee=fee, hedge_t_left=round(t_left, 2)), text)
    return text


def _record_part2(pos: Pos, price: float, spent: float, shares: float, now: float, lat_ms: float | None = None) -> str:
    fee2 = S.fee_for(pos.asset, pos.tf, spent, price)
    pos.shares += shares
    pos.spent += spent
    pos.fee += fee2
    pos.rest = 0.0
    t_left = pos.end - now
    text = (f"🪜 остаток ${spent:.2f} по {price:.3f} за {t_left:.1f} с"
            + (f", {lat_ms:.0f} мс" if lat_ms is not None else ""))
    _append(pos, dict(size_usdc=round(pos.spent, 2), shares=round(pos.shares, 4),
                      price=round(pos.spent / pos.shares, 4), fee_usdc=round(pos.fee, 6), part2_usdc=round(spent, 2),
                      part2_price=round(price, 4), part2_t_left=round(t_left, 2)), text)
    return text


def _skip_part2(pos: Pos, why: str) -> None:
    _append(pos, {}, f"🪜 остаток ${pos.rest:.2f} не докуплен: {why}")
    pos.rest = 0.0
    pos.due = None


# ------------------------------------------------------------- хедж ----

async def _hedge(pos: Pos, ask: float, z: float, src: str, now: float) -> None:
    cap = float(_rs("follow_hedge_max"))
    want = max(MIN_HEDGE_USDC, round(pos.shares * ask, 2))
    if pos.dry:
        price, spent = S.dry_fill(pos.opp, cap, want)
        if price is None or spent <= 0:
            pos.hedge_tries += 1
            return
        _record_hedge(pos, price, spent, spent / price, now, z, src)
        return
    if not settings.POLY_PRIVATE_KEY or _rs("dry_run"):
        pos.hedge_tries = HEDGE_MAX_TRIES
        return
    pos.busy = True
    S._spawn(_hedge_live(pos, ask, want, z, src))


async def _hedge_live(pos: Pos, ask: float, want: float, z: float, src: str) -> None:
    """Реальный хедж: FAK BUY другой стороны по ≤follow_hedge_max на ~столько же акций."""
    from src import polymarket_client
    t0 = time.monotonic()
    try:
        tick = book_stream.tick_size(pos.opp)
        cap = polymarket_client.round_price_for_buy(float(_rs("follow_hedge_max")), tick)
        resp = await polymarket_client.place_buy_order(pos.opp, cap, want, tick, order_type="FAK")
        got = S._parse_buy(resp, polymarket_client.buy_amount(want, cap) or want, cap)
        lat = (time.monotonic() - t0) * 1000
        if not got:
            pos.hedge_tries += 1
            return
        spent, shares, _oid, _status = got
        price = round(spent / shares, 4) if shares else cap
        _record_hedge(pos, price, spent, shares, time.time(), z, src, lat)
        await S.notify(f"🛡 👣 Хедж {pos.asset.upper()} {pos.tf}: купил {_other(pos.side)} {shares:.1f} акц. по "
                       f"{price:.3f} (${spent:.2f}) за {pos.end - time.time():.0f} с до конца — быстрые цены бирж "
                       f"ушли к цене старта (запас {z:.2f}σ). Если {pos.side} всё же выиграет — потеряем только эти "
                       f"${spent:.2f}.")
        S._spawn(S.refresh_bank(force=True))
    except Exception as exc:  # noqa: BLE001
        if polymarket_client.is_no_fill_error(exc):
            pos.hedge_tries += 1
        else:
            pos.hedge_tries = HEDGE_MAX_TRIES
            log.warning("👣 хедж: %s", exc)
            if polymarket_client.is_fatal_error(exc):
                await S._notify_error("follow", pos.asset, exc)
    finally:
        pos.busy = False


# ---------------------------------------------------------- остаток ----

def _part2_check(pos: Pos, now: float) -> tuple[float | None, str]:
    if pos.hedged:
        return None, "был хедж"
    if _rs("follow_lead"):
        st, why = S.lock_state(pos.asset, pos.start, pos.end, now)
        if st is None:
            return None, why
        if st["side"] != pos.side:
            return None, "лидер по формуле сменился"
    ask = _fresh_ask(pos.token)
    pmin, pmax = S.price_range("follow")
    if ask is None:
        return None, "нет продавца"
    if ask > pmax + 1e-9:
        return None, f"цена ушла выше {pmax:.2f} ({ask:.2f})"
    if ask < pmin - 1e-9:
        return None, f"цена упала ниже {pmin:.2f} ({ask:.2f})"
    return ask, ""


async def _part2(pos: Pos, now: float) -> None:
    pos.due = None
    ask, why = _part2_check(pos, now)
    if ask is None:
        _skip_part2(pos, why)
        return
    pmax = round(S.price_range("follow")[1], 2)
    if pos.dry:
        price, spent = S.dry_fill(pos.token, pmax, pos.rest)
        if price is None or spent < S.MIN_TRADE_USDC:
            _skip_part2(pos, "мало объёма")
            return
        _record_part2(pos, price, spent, spent / price, now)
        return
    blocked = S.live_blocked(now)
    if blocked:
        _skip_part2(pos, blocked)
        return
    pos.busy = True
    S._spawn(_part2_live(pos, pmax))


async def _part2_live(pos: Pos, cap: float) -> None:
    """Реальный остаток: FAK по ≤cap, до 2 попыток."""
    from src import polymarket_client
    t0 = time.monotonic()
    got, last = None, ""
    try:
        for _i in range(2):
            try:
                tick = book_stream.tick_size(pos.token)
                cap2 = polymarket_client.round_price_for_buy(cap, tick)
                resp = await polymarket_client.place_buy_order(pos.token, cap2, pos.rest, tick, order_type="FAK")
                got = S._parse_buy(resp, polymarket_client.buy_amount(pos.rest, cap2) or pos.rest, cap2)
                if got:
                    break
                last = f"не исполнился по ≤{cap:.2f}"
            except Exception as exc:  # noqa: BLE001
                if polymarket_client.is_no_fill_error(exc):
                    last = f"не исполнился по ≤{cap:.2f}"
                else:
                    last = f"ошибка: {exc}"[:150]
                    if polymarket_client.is_fatal_error(exc):
                        await S._notify_error("follow", pos.asset, exc)
                        break
            await asyncio.sleep(0.2)
        lat = (time.monotonic() - t0) * 1000
        if not got:
            _skip_part2(pos, f"{last}; {lat:.0f} мс")
            return
        spent, shares, _oid, _status = got
        price = round(spent / shares, 4) if shares else cap
        _record_part2(pos, price, spent, shares, time.time(), lat)
        await S.notify(f"✅ 👣 Докупил остаток {pos.asset.upper()} {pos.tf}: {pos.side} ${spent:.2f} по {price:.3f} "
                       f"(всего ${pos.spent:.2f}, {lat:.0f} мс)")
        S._spawn(S.refresh_bank(force=True))
    finally:
        pos.busy = False


# ------------------------------------------------------------- цикл ----

async def tick(now: float | None = None) -> None:
    now = time.time() if now is None else now
    sample(now)
    mode = str(_rs("follow_hedge") or "off")
    zmin, qmax = float(_rs("follow_hedge_z")), float(_rs("follow_hedge_max"))
    for key, pos in list(_pos.items()):
        if now >= pos.end:
            _pos.pop(key, None)
            continue
        if pos.busy:
            continue
        t_left = pos.end - now
        hedge_on = mode == "on" or (mode == "test" and pos.dry)
        if (hedge_on and not pos.hedged and pos.hedge_tries < HEDGE_MAX_TRIES and pos.shares > 0
                and t_left > float(settings.FOLLOW_HEDGE_TO_SEC)):
            z, src = z_fast(pos, now)
            pos.last_z = z
            if z is not None and z < zmin:
                if pos.alarm_ts is None:
                    pos.alarm_ts = now
                ask = _fresh_ask(pos.opp)
                if ask is not None and ask <= qmax + 1e-9:
                    await _hedge(pos, ask, z, src, now)
                    continue
        if pos.rest > 0 and pos.due is not None and now >= pos.due:
            await _part2(pos, now)


async def run_forever() -> None:
    while True:
        try:
            if S.on("follow") or _pos:
                await tick()
        except Exception as exc:  # noqa: BLE001
            log.warning("👣 защита: %s", exc)
        await asyncio.sleep(max(0.05, settings.FOLLOW_WATCH_MS / 1000.0))


# ------------------------------------------------------------ сводка ----

def lines(since_ts: float = 0, until_ts: float | None = None) -> list[str]:
    rows = [t for t in storage.trades_since(int(since_ts), "follow")
            if (until_ts is None or t["ts"] < until_ts) and S._is_buy(t)]
    out = []
    for dry, name in ((1, "тест"), (0, "реальные")):
        mine = [t for t in rows if t["dry_run"] == dry]
        planned = [t for t in mine if (t.get("plan_rest") or 0) > 0]
        hedged = [t for t in mine if (t.get("hedge_shares") or 0) > 0]
        if planned:
            done = sum(1 for t in planned if (t.get("part2_usdc") or 0) > 0)
            out.append(f"🪜 Частями ({name}): {len(planned)} — остаток докуплен в {done}, не докуплен в "
                       f"{len(planned) - done}")
        if hedged:
            done = [t for t in hedged if t["outcome"]]
            saved = [t for t in done if t["outcome"] != t["side"]]
            wasted = [t for t in done if t["outcome"] == t["side"]]
            got = sum((t["hedge_shares"] or 0) - (t["hedge_usdc"] or 0) - (t["hedge_fee"] or 0) for t in saved)
            cost = sum((t["hedge_usdc"] or 0) + (t["hedge_fee"] or 0) for t in wasted)
            out.append(f"🛡 Хедж ({name}): {len(hedged)} — спас {len(saved)} (+${got:.2f}), зря {len(wasted)} "
                       f"(−${cost:.2f})" + (f", ждут итога {len(hedged) - len(done)}" if len(done) < len(hedged) else ""))
    if until_ts is None:
        live = [p for p in _pos.values()]
        if live:
            zs = ", ".join(f"{p.side} {'🧪' if p.dry else '🔴'} z={p.last_z:.2f}" for p in live if p.last_z is not None)
            out.append(f"Под защитой сейчас: {len(live)}" + (f" ({zs})" if zs else ""))
    return out
