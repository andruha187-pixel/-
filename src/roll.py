"""
⛓ Разгон (roll, v3.3.16) — те же входы, что у ⛓ След-блокчейн, но со своим банком: в каждую ставку уходит roll_pct % этого
банка (100% — всё), выигрыш остаётся в нём. Основной кошелёк больше банка не теряет.

Забег — от roll_stake $ до цели roll_goal или до проигрыша. Банк забега = старт + итоги его ставок (строки trades после
after_id забега, storage.rolls), поэтому рестарт ничего не сбивает. Следующая ставка — только когда известен итог прошлой: она ставит уже
весь выигрыш. Дошёл до цели или проиграл — реальные ставки останавливаются сами (roll_live → нет), в Telegram — итог; в тесте
новый забег начинается сразу, так копится статистика «сколько доходит до цели».

Вход: его покупка в блокчейне прошла те же условия, что у ⛓ (участок, его цена, лидер, ⏭ пропуск), окно 5m, а ask сейчас
≤ roll_pmax. По умолчанию 0.98, а не 0.99: на 0.99 ставка приносит втрое меньше, а рискует тем же всем банком. ⛓ может быть
выключена или в тесте — Разгону это не мешает.

Свой банк — значит отдельно от остальных: в дневной стоп его ставки не идут (и он его не ждёт), а «% банка» других
стратегий считается без него.
"""
from __future__ import annotations
import asyncio
import logging
import math
import time

from config import settings
from src import runtime_state, storage
from src import strategies as S

log = logging.getLogger("roll")

CODE = "roll"
NEXT = "Новый забег — ⛓ Разгон → 🧪 тест → 🔴"
CACHE_SEC = 30.0

_cache: dict = {}                 # тест? -> (когда, состояние)
_sent: set = set()                # (тест?, монета, старт) — ставка этого окна уже ушла или купилась
_skip: set = set()                # (монета, старт) — ⏭ окно пропускаем
last: dict = {"ts": 0.0, "why": ""}


def reset() -> None:
    _cache.clear()
    _sent.clear()
    _skip.clear()
    last.update(ts=0.0, why="")


def _rs(key: str):
    return runtime_state.get(key)


def cap() -> float:
    return round(float(_rs("roll_pmax")), 2)


def least() -> float:
    """Меньше этого ставку биржа не возьмёт: 5 акций по потолку."""
    return round(S.MIN_ORDER_SHARES * cap() + 0.01, 2)


# -------------------------------------------------------------- банк ----

def state(dry: bool) -> dict | None:
    """Идущий забег: run (storage.rolls), bank, open (есть ставка без итога), bets, wins, gain (средний выигрыш на $)."""
    got = _cache.get(dry)
    if got and time.monotonic() - got[0] < CACHE_SEC:
        return got[1]
    run = next(iter(storage.rolls(dry, 1)), None)
    out = None
    if run and not run["end_ts"]:
        rows = [t for t in storage.trades_after(CODE, dry, run["after_id"]) if S._is_buy(t)]
        done = [t for t in rows if t["outcome"]]
        plus = [t["pnl_usdc"] / t["size_usdc"] for t in done if (t["pnl_usdc"] or 0) > 0]
        out = dict(run=run, bank=round(max(0.0, run["start_usdc"] + sum(t["pnl_usdc"] or 0.0 for t in done)), 2),
                   open=len(done) < len(rows), open_usdc=sum(t["size_usdc"] for t in rows if not t["outcome"]),
                   bets=len(rows), wins=sum(1 for t in done if t["outcome"] == t["side"]), settled=len(done),
                   gain=sum(plus) / len(plus) if len(plus) >= 5 else None)
    _cache[dry] = (time.monotonic(), out)
    return out


def begin(dry: bool, now: float | None = None) -> dict:
    storage.roll_new(dry, float(_rs("roll_stake")), int(S._clock() if now is None else now))
    _cache.clear()
    return state(dry)


def _close(dry: bool, st: dict, result: str) -> None:
    run = st["run"]
    storage.roll_update(dry, run["id"], end_ts=int(S._clock()), end_usdc=st["bank"], bets=st["bets"], result=result,
                        peak_usdc=max(run["peak_usdc"] or 0.0, st["bank"], run["start_usdc"]))
    _cache.clear()


def order_usdc(st: dict, dry: bool) -> float:
    """Сколько поставить: roll_pct % банка, но не меньше 5 акций; 0 — не на что."""
    need = least()
    if st["bank"] < need - 1e-9:
        return 0.0
    usdc = max(math.floor(st["bank"] * float(_rs("roll_pct")) + 1e-6) / 100, need)
    usdc = min(usdc, st["bank"])
    wallet = S._bank["wallet"]
    if not dry and wallet is not None and wallet < usdc:                  # остальное сейчас в чужих ставках
        usdc = math.floor(wallet * 100) / 100
    return usdc if usdc >= need - 1e-9 else 0.0


def reserved() -> float:
    """Сколько $ кошелька сейчас занято банком реального забега (без открытой ставки — её в кошельке уже нет)."""
    if not (S.on(CODE) and S.live(CODE)):
        return 0.0
    st = state(False)
    return max(0.0, st["bank"] - st["open_usdc"]) if st else 0.0


def stake_text() -> str:
    st = state(not S.live(CODE))
    bank = st["bank"] if st else float(_rs("roll_stake"))
    return f"{_rs('roll_pct'):g}% своего банка (сейчас ${bank:.2f})"


def left_bets(st: dict) -> int | None:
    """Сколько ещё выигрышей подряд до цели."""
    goal = float(_rs("roll_goal") or 0)
    if goal <= st["bank"]:
        return None
    g = (st["gain"] or (0.028 if cap() <= 0.98 else 0.018)) * float(_rs("roll_pct")) / 100
    return max(1, math.ceil(math.log(goal / st["bank"]) / math.log1p(g))) if st["bank"] > 0 else None


# ------------------------------------------------------------- решение ----

def blocked() -> str:
    """Почему реальную сейчас нельзя ("" — можно). Дневной стоп не смотрим: у Разгона свой банк."""
    if not settings.POLY_PRIVATE_KEY:
        return "нет ключа POLY_PRIVATE_KEY"
    if _rs("dry_run"):
        return "бот в 🧪 DRY RUN"
    return ""


def _note(why: str, now: float) -> None:
    last.update(ts=now, why=why)
    S._why[CODE][why] += 1


def on_buy(d: dict, info: tuple, t_left: float, now: float, leader: str, ask: float | None, lock: dict | None) -> None:
    """Его покупка в блокчейне (src/chain_follow.py): прошла условия ⛓ — ставим из своего банка."""
    from src import chain_follow, wallet
    asset, tf, start, _end, side, _slug = info
    if not S.on(CODE) or tf != "5m" or d["order_side"] != "BUY":
        return
    if (asset, start) in _skip:
        return
    why = chain_follow.fits(d, t_left, side, leader)
    if why.startswith(wallet.SKIP_MARK):
        if len(_skip) > 5000:
            _skip.clear()
        _skip.add((asset, start))
    pmin = S.price_range(CODE)[0]
    if not why and (ask is None or float(ask) > cap() + 1e-9):
        why = f"дороже {cap():.2f}"
    if not why and float(ask) < pmin - 0.011:
        why = "рынок ушёл: его сторона уже дешевле"
    if why:
        _note(why, now)
        return
    if S.live(CODE):
        _bet(False, d, info, t_left, now, leader, float(ask), lock)       # реальная — первой
    _bet(True, d, info, t_left, now, leader, float(ask), lock)


def _bet(dry: bool, d: dict, info: tuple, t_left: float, now: float, leader: str, ask: float, lock: dict | None) -> None:
    asset, tf, start, end, side, slug = info
    key = (dry, asset, start)
    if key in _sent or storage.trade_exists(CODE, asset, start, dry_run=dry):
        return
    if not dry:
        why = blocked()
        if why:
            S._live_note[CODE].update(why=why, ts=now)
            return
    st = state(dry)
    if st is None:                                        # тест — сразу следующий забег; реальный после цели или проигрыша
        st = begin(dry, now)                              # сюда не дойдёт: roll_live уже выключен
    if st["open"]:
        if dry:
            _note("ждём итог прошлой ставки", now)
        else:
            S._live_note[CODE].update(why="ждём итог прошлой ставки", ts=now)
        return
    usdc = order_usdc(st, dry)
    if usdc <= 0:
        text = refresh(dry)
        if not dry:
            S._live_note[CODE].update(why="в кошельке нет свободных денег на ставку" if not text else "банк кончился", ts=now)
        return
    if len(_sent) > 5000:
        _sent.clear()
    _sent.add(key)
    note = (f"⛓ его покупка {d['size']:g} акций по {d['price']:.3f} за {t_left:.1f} с до конца; банк ${st['bank']:.2f}, "
            f"ставка {usdc / st['bank'] * 100:.0f}%; лидер по формуле {leader or '?'}")
    base = dict(ts=int(now), strategy=CODE, asset=asset, tf=tf, start_ts=start, end_ts=end, slug=slug, side=side,
                token_id=d["token"], t_left=round(t_left, 2), price_now=lock["price_now"] if lock else None,
                strike=round(lock["k"], 8) if lock else None, dist_pct=round(lock["gap_pct"], 5) if lock else None, ask=ask)
    S._spawn((_test if dry else _real)(key, base, usdc, note, now))


def _attempt(base: dict, mode: str, path: str, usdc: float, t0: float, before: dict, got: tuple | None, err: str) -> None:
    S._att_log(ts=S._clock(), try_no=1, mode=mode, path=path, strategy=CODE, asset=base["asset"], start_ts=base["start_ts"],
               side=base["side"], t_left=base["t_left"], ask=base["ask"], cap=cap(), usdc=usdc, price_now=base["price_now"],
               latency_ms=round((time.monotonic() - t0) * 1000, 1), status="FILLED" if got else "NOFILL",
               error=err[:200] or None, filled_usdc=round(got[0], 4) if got else 0.0,
               filled_shares=round(got[1], 4) if got else 0.0, fill_price=round(got[0] / got[1], 4) if got else None, **before)


async def _test(key: tuple, base: dict, usdc: float, note: str, now: float) -> None:
    """Тест покупает по стакану, каким он будет через ETHC3_TEST_DELAY_MS: столько реальный ордер идёт до биржи."""
    t0, token = time.monotonic(), base["token_id"]
    before = S._book_now(token)
    await asyncio.sleep(max(0.0, float(settings.ETHC3_TEST_DELAY_MS) / 1000.0))
    why = S.lag_why(token)
    price, spent = (None, 0.0) if why else S.dry_fill(token, cap(), usdc)
    ok = price is not None and spent >= S.MIN_TRADE_USDC
    _attempt(base, "dry", "sim", usdc, t0, before, (spent, spent / price) if ok else None, why)
    if not ok:
        _sent.discard(key)                                # его следующая покупка в этом окне — ещё одна попытка
        _note("не успел: дешёвых продавцов уже нет", now)
        return
    storage.trade_log(**base, price=price, size_usdc=spent, shares=round(spent / price, 4), dry_run=1, status="DRY",
                      fee_usdc=S.fee_for(base["asset"], base["tf"], spent, price), note=note[:300])
    _cache.clear()


async def _real(key: tuple, base: dict, usdc: float, note: str, now: float) -> None:
    """Реальная: готовым ордером (подписан на подходе к участку, chain_follow.prepare), иначе обычной отправкой."""
    from src import wallet
    t0, token = time.monotonic(), base["token_id"]
    before = S._book_now(token)
    got, why, paths = await wallet.send_buy(token, cap(), usdc, base["asset"], p=CODE)
    path = " → ".join(paths) or "?"
    _attempt(base, "live", paths[-1] if paths else "?", usdc, t0, before, got[:2] if got else None, "" if got else why)
    if not got:
        _sent.discard(key)
        S._live_note[CODE].update(why=why or "не исполнилось", ts=now)
        return
    spent, shares, oid, status = got
    price = round(spent / shares, 4) if shares else cap()
    ms = (time.monotonic() - t0) * 1000
    tid = storage.trade_log(**base, price=price, size_usdc=round(spent, 2), shares=round(shares, 4), dry_run=0,
                            fee_usdc=S.fee_for(base["asset"], base["tf"], spent, price), status=status or "matched",
                            order_id=oid, note=(f"{ms:.0f} мс ({path}); " + note)[:300])
    _cache.clear()
    flip = await wallet.flip_check(CODE, base, tid, token, wallet.opposite(token, S._clock(), "followc"), spent, shares)
    S._spawn(S.refresh_bank(force=True))
    await S.notify(f"✅ ⛓ Разгон {base['asset'].upper()}: {base['side']} ${spent:.2f} по {price:.3f} за {base['t_left']:.0f} с "
                   f"до конца ({ms:.0f} мс)")
    if flip:
        await S.notify(flip)


# --------------------------------------------------------------- итог ----

def refresh(dry: bool) -> str:
    """Проверить забег после итога ставки: цель, проигрыш или дальше. → строка для Telegram."""
    _cache.clear()
    st = state(dry)
    if st is None or st["open"]:
        return ""
    run, bank = st["run"], st["bank"]
    goal = float(_rs("roll_goal") or 0)
    peak = max(run["peak_usdc"] or 0.0, bank)
    n = S.bets_text(st["bets"])
    if bank < least() - 1e-9:
        _close(dry, st, "проигран")
        if not dry:
            runtime_state.set("roll_live", False)
        return (f"💥 ⛓ Разгон: банк проигран — было ${run['start_usdc']:.2f}, пик ${peak:.2f}, {n}. Реальные ставки "
                f"остановил. {NEXT}.")
    if goal and bank >= goal - 0.005:
        _close(dry, st, "цель")
        if not dry:
            runtime_state.set("roll_live", False)
        return (f"🎯 ⛓ Разгон дошёл до цели: ${run['start_usdc']:.2f} → ${bank:.2f}, {n}. Реальные ставки остановил, деньги в "
                f"кошельке. {NEXT}.")
    if peak > (run["peak_usdc"] or 0.0):
        storage.roll_update(dry, run["id"], peak_usdc=peak)
        _cache.clear()
    more = left_bets(st)
    return f"⛓ Разгон: банк ${bank:.2f} (старт ${run['start_usdc']:.2f}, {n})" + (
        f", до цели ${goal:g} — ещё ~{more} выигрышей" if more else "")


def on_settled(t: dict) -> str:
    """Итог ставки записан (S.settle_trades). → что дописать в сообщение об итоге реальной ставки."""
    return refresh(bool(t["dry_run"]))


# ------------------------------------------------------------- кнопки ----

def go_live() -> str:
    """🔴: продолжить незаконченный реальный забег или начать новый."""
    st = state(False)
    if st and (st["open"] or st["bank"] >= least()):
        return f"продолжаю забег: банк ${st['bank']:.2f}"
    if st:
        _close(False, st, "проигран")
    st = begin(False)
    return f"новый забег: банк ${st['bank']:.2f}"


def restart(dry: bool) -> str:
    """🔄 Новый забег."""
    st = state(dry)
    if st and st["open"]:
        return "⚠️ Ставка ещё в игре — новый забег можно начать, когда станет известен её итог."
    if st:
        if st["bets"]:
            _close(dry, st, "остановлен")
        else:                                             # ставок ещё не было — просто меняем сумму
            storage.roll_update(dry, st["run"]["id"], start_usdc=float(_rs("roll_stake")), peak_usdc=float(_rs("roll_stake")))
            _cache.clear()
            return f"✅ Банк забега: ${state(dry)['bank']:.2f}."
    st = begin(dry)
    return f"✅ Новый забег ({'тест' if dry else 'реал'}): банк ${st['bank']:.2f}."


def start_changed() -> str:
    """Поменяли стартовый банк: забег без ставок берёт новую сумму сразу, начатый доигрывает со своей."""
    out = f"✅ Банк нового забега: ${_rs('roll_stake'):g}."
    if 0 < float(_rs("roll_goal") or 0) <= float(_rs("roll_stake")):       # цель оказалась не больше банка
        runtime_state.set("roll_goal", float(_rs("roll_stake")) * 4)
        out += f" Цель поднял до ${_rs('roll_goal'):g}."
    for dry in (True, False):
        st = state(dry)
        if st and not st["bets"]:
            storage.roll_update(dry, st["run"]["id"], start_usdc=float(_rs("roll_stake")), peak_usdc=float(_rs("roll_stake")))
            _cache.clear()
        elif st and not dry:
            out += f" Идущий реальный забег играет со своим (${st['bank']:.2f}); начать заново — «🔄 Новый забег»."
    return out


# ------------------------------------------------------------- экраны ----

def rule_text() -> str:
    goal = float(_rs("roll_goal") or 0)
    lo, hi = S.price_range("followc")
    return (f"его покупка в блокчейне на условиях ⛓ (за {_rs('followc_from')}–{_rs('followc_to')} с до конца, его цена "
            f"{lo:.2f}–{hi:.2f}) → та же сторона по ≤{cap():.2f} на {_rs('roll_pct'):g}% своего банка; следующая ставка — после "
            f"итога прошлой. Забег: от ${_rs('roll_stake'):g} до " + (f"цели ${goal:g} или до проигрыша" if goal
                                                                      else "проигрыша (цели нет)"))


def _run_line(name: str, st: dict | None, none: str) -> str:
    if st is None:
        return f"{name}: {none}"
    run = st["run"]
    more = left_bets(st)
    return (f"{name}: банк ${st['bank']:.2f} (старт ${run['start_usdc']:.2f}, {time.strftime('%d.%m %H:%M', time.gmtime(run['start_ts']))} "
            f"UTC), {S.bets_text(st['bets'])}" + (", одна в игре" if st["open"] else "")
            + (f", до цели ещё ~{more} выигрышей" if more else ""))


def _past_line(name: str, dry: bool) -> str | None:
    rows = [r for r in storage.rolls(dry) if r["end_ts"] and r["bets"]]
    if not rows:
        return None
    n = lambda x: sum(1 for r in rows if r["result"] == x)  # noqa: E731
    tail = "; ".join(f"${r['start_usdc']:g} → ${r['end_usdc']:.0f} за {r['bets']} (пик ${r['peak_usdc'] or 0:.0f})" for r in rows[:3])
    return f"Забеги, {name}: {len(rows)} — до цели {n('цель')}, проиграно {n('проигран')}. Последние: {tail}"


def lines() -> list[str]:
    from src import presign
    out = [_run_line("🔴 Реал", state(False), "забега нет — начнётся по кнопке 🔴"),
           _run_line("🧪 Тест", state(True), "начнётся с первой его покупки")]
    out += [x for x in (_past_line("реал", False), _past_line("тест", True)) if x]
    if last["ts"]:
        out.append(f"Последняя его покупка без ставки ({time.strftime('%H:%M', time.gmtime(last['ts']))} UTC): {last['why']}")
    if S.live(CODE):
        out.append("Предподпись ордеров: " + presign.status_text(settings.FOLLOW_PRESIGN))
    out.append("Свой банк: в дневной стоп не входит, «% банка» других стратегий считается без него.")
    return out


def confirm_lines() -> list[str]:
    st = state(False)
    going = st and (st["open"] or st["bank"] >= least())
    goal = float(_rs("roll_goal") or 0)
    pct = float(_rs("roll_pct"))
    return [(f"Продолжу забег: банк ${st['bank']:.2f}." if going else f"Банк забега: ${_rs('roll_stake'):g} из кошелька.")
            + f" В каждую ставку — {pct:g}%.",
            (f"Цель ${goal:g}: дойдёт — остановлюсь и напишу." if goal else "Цели нет: играет, пока не проиграет."),
            ("Один проигрыш забирает весь банк. " if pct >= 99 else "")
            + "По истории входов ⛓ проигрыш — примерно 1 на 300 окон, но это немного данных.",
            "Дневной стоп этот банк не защищает."
            + (" ⛓ След-чейн тоже в реале: в одном окне купят обе, и проигрыш будет общим." if S.on("followc") and S.live("followc")
               else "")]
