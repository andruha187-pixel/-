"""
🛡 Переворот (v3.3): реальная покупка исполнилась намного дешевле сигнала — значит, пока ордер шёл к бирже (0.3–1 с),
рынок перевернулся, и мы купили уже не фаворита, а «монетку».

Случай 12.12 18:29: 🔒 Замок, сигнал DOWN по 0.96, за ~1 с BTC прыгнул на $31, FAK исполнился по 0.53 на $29.91 →
−$30.6. FAK на покупку нельзя ограничить снизу, поэтому защита — после исполнения: если цена покупки ниже ask сигнала
на ≥ flip_gap, сразу покупаем другую сторону на столько же акций, но только пока пара «наша цена + её» не дороже
flip_pair (по умолчанию 1.15). Тогда исход уже не важен: потеря ≤ (пара − 1) на акцию вместо всей ставки.

Если другая сторона уже дорогая (переворот закончился, она стоит 0.9+), хедж почти ничего не спас бы — он лишь
зафиксировал бы потерю. Тогда не хеджируем и пишем почему: остаётся шанс, что наша сторона всё же выиграет.

Только реальные ставки (тестовые исполняются по цене сигнала — переворотов там нет). Хедж — в той же строке trades
(hedge_*), итог ставки считается вместе с ним (strategies.row_pnl), в Telegram — сообщение.
"""
from __future__ import annotations
import asyncio
import logging
import time

from src import book_stream, runtime_state, storage
from src import strategies as S

log = logging.getLogger("flip")

NOTE_MAX = 300
TRIES = 2
BOOK_MAX_AGE_MS = 5_000
stats: dict = {"checked": 0, "flips": 0, "hedged": 0, "skipped": 0, "last": ""}


def reset() -> None:
    stats.update(checked=0, flips=0, hedged=0, skipped=0, last="")


def settings_text() -> str:
    if not runtime_state.get("flip_on"):
        return "выключен"
    return (f"купилось дешевле сигнала на ≥{runtime_state.get('flip_gap') * 100:.0f}¢ — сразу другая сторона, если пара "
            f"≤{runtime_state.get('flip_pair'):.2f}")


def _append(row_id: int, fields: dict, text: str) -> None:
    row = storage.trade_get(row_id) or {}
    note = (row.get("note") or "")
    note = (note + "; " if note else "") + text
    storage.trade_update(row_id, **fields, note=note[:NOTE_MAX])


def _fresh_ask(token: str) -> float | None:
    if not book_stream.is_fresh(token, BOOK_MAX_AGE_MS):
        return None
    a = book_stream.best_ask(token)
    return float(a) if a is not None else None


def _other(side: str) -> str:
    return "DOWN" if side == "UP" else "UP"


async def check(p: str, *, asset: str, tf: str, row_id: int | None, token: str, opp: str | None, side: str,
                sig_ask: float | None, spent: float, shares: float, end_ts: float) -> str | None:
    """После реальной покупки стратегии p: исполнилось на ≥ flip_gap дешевле ask сигнала — хедж (или объяснение,
    почему нет). Возвращает текст для Telegram или None (переворота не было / защита выключена)."""
    if not runtime_state.get("flip_on") or not row_id or not opp or shares <= 0 or spent <= 0 or not sig_ask:
        return None
    stats["checked"] += 1
    price = spent / shares
    gap = float(sig_ask) - price
    if gap < float(runtime_state.get("flip_gap")) - 1e-9:
        return None
    stats["flips"] += 1
    short = S.META.get(p, {}).get("short", p)
    max_pair = float(runtime_state.get("flip_pair"))
    cap = round(min(0.99, max_pair - price), 2)
    head = (f"🛡 Переворот: {short} {asset.upper()} {side} купился по {price:.3f} вместо {float(sig_ask):.2f} "
            f"(на {gap * 100:.0f}¢ дешевле — рынок развернулся, пока ордер шёл)")
    ask = _fresh_ask(opp)
    if ask is None or cap < 0.01 or ask > cap + 1e-9:
        stats["skipped"] += 1
        why = ("нет свежего стакана другой стороны" if ask is None else
               f"{_other(side)} уже {ask:.2f}: пара {price + ask:.2f} > {max_pair:.2f} — хедж зафиксировал бы почти всю "
               f"потерю, оставляю шанс")
        text = f"{head}. Не хеджирую: {why}."
        _append(row_id, {}, f"🛡 переворот −{gap * 100:.0f}¢, без хеджа: {why}")
        stats["last"] = text
        return text
    return await _hedge(p, asset=asset, tf=tf, row_id=row_id, opp=opp, side=side, price=price, shares=shares,
                        ask=ask, cap=cap, end_ts=end_ts, head=head, gap=gap)


async def _hedge(p: str, *, asset: str, tf: str, row_id: int, opp: str, side: str, price: float, shares: float,
                 ask: float, cap: float, end_ts: float, head: str, gap: float) -> str:
    from src import polymarket_client
    t0 = time.monotonic()
    per = min(cap, ask + 0.02)                                 # ≈ цена хеджа (ask + 2¢, не выше потолка)
    want = round(shares * per, 2)                              # ≈ столько же акций, сколько купили
    want = max(want, round(S.MIN_ORDER_SHARES * per + 0.01, 2), 1.0)   # биржа: не меньше 5 акций и $1
    tick = book_stream.tick_size(opp)
    cap_r = polymarket_client.round_price_for_buy(cap, tick)
    got, last = None, ""
    for i in range(TRIES):
        try:
            resp = await polymarket_client.place_buy_order(opp, cap_r, want, tick, order_type="FAK")
            got = S._parse_buy(resp, polymarket_client.buy_amount(want, cap_r) or want, cap_r)
            if got:
                break
            last = f"не исполнился по ≤{cap_r:.2f}"
        except Exception as exc:  # noqa: BLE001
            last = f"{exc}"[:150]
            if not polymarket_client.is_no_fill_error(exc):
                log.warning("🛡 переворот, хедж: %s", exc)
                break
        if i + 1 < TRIES:
            await asyncio.sleep(0.15)
    lat = (time.monotonic() - t0) * 1000
    if not got:
        stats["skipped"] += 1
        text = f"{head}. Хедж {_other(side)} не купился ({last}) — ставка осталась как есть."
        _append(row_id, {}, f"🛡 переворот −{gap * 100:.0f}¢, хедж не купился: {last}")
        stats["last"] = text
        return text
    h_usdc, h_sh, _oid, _st = got
    h_price = round(h_usdc / h_sh, 4) if h_sh else cap_r
    fee = S.fee_for(asset, tf, h_usdc, h_price)
    t_left = end_ts - time.time()
    pair = price + h_price
    covered = min(shares, h_sh)
    loss = covered * (pair - 1.0)
    _append(row_id, dict(hedge_usdc=round(h_usdc, 2), hedge_shares=round(h_sh, 4), hedge_price=h_price,
                         hedge_fee=fee, hedge_t_left=round(t_left, 2)),
            f"🛡 переворот −{gap * 100:.0f}¢: хедж {_other(side)} {h_sh:.1f} акц. по {h_price:.3f} (${h_usdc:.2f}), "
            f"пара {pair:.2f}, {lat:.0f} мс")
    _mark_guard(row_id)
    stats["hedged"] += 1
    text = (f"{head}. Купил {_other(side)} {h_sh:.1f} акц. по {h_price:.3f} (${h_usdc:.2f}, {lat:.0f} мс): пара "
            f"{pair:.2f} — исход больше не важен, потеря ≈ ${loss:.2f} вместо до ${price * shares:.2f}.")
    stats["last"] = text
    S._spawn(S.refresh_bank(force=True))
    return text


def _mark_guard(row_id: int) -> None:
    """👣: позиция уже прикрыта — быстрый хедж 👣 (follow_guard) второй раз не покупает."""
    try:
        from src import follow_guard
        for pos in follow_guard.positions():
            if pos.row_id == row_id:
                pos.hedged = True
    except Exception:  # noqa: BLE001
        pass


def line() -> str:
    return (f"🛡 Переворот: {settings_text()}" + (f" · с запуска переворотов {stats['flips']}, хеджей {stats['hedged']}"
                                                if stats["flips"] else ""))
