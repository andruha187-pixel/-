"""
👣 След — повтор входов кошелька hanbaoji888 (FOLLOW_WALLET).

Почерк (его 536 сделок 02–09.12, выиграли все): только BTC, окна 5m и 15m, покупка по рынку за 5–62 с до конца,
цена 0.94–0.99, размер 80/81/120 акций или на $80/$120 (80.8 акции = $80 по 0.99). Размеры бот
держит сам («авто»): по его последним сделкам из истории; сменит он сумму — через 3 сделки новый размер уже в почерке,
старый уходит, когда пропадёт из последних 60 сделок (и приходит сообщение в Telegram). Разбор 15.12: «авто» было
выключено, и бот ставил по списку «50,75,80,120» — 370 из 453 сигналов оказались чужими сделками на 50 акций / $50.
v3.3: авто снова включено (разовая правка настроек), почерк учится сразу при запуске, на экране — по скольким сделкам.
Тот же кошелёк по блокчейну (без угадывания) — ⛓ src/chain_follow.py, отдельная стратегия followc. Поток сделок рынка
(WS last_trade_price) приходит сразу, но без кошелька: бот ловит сделки его почерка и сразу ставит на ту же сторону
(🧪 тест; 🔴 — реальный FAK по ≤ follow_pmax). По архиву: через 1 с после его первого входа купить по ≤0.99 можно было
в 46% рынков, средняя цена 0.970, +3.5% на ставку (пока он не ошибается).

Проверка: раз в FOLLOW_POLL_SEC бот берёт его сделки из публичной истории (data-api.polymarket.com/trades?user=…) и
помечает сигналы: «он» (совпали токен, время ±3 с, размер) или «не он» (FOLLOW_CONFIRM_WAIT_SEC прошло, а совпадения
нет), считает, какие его сделки бот пропустил, и на сколько секунд история отстаёт. Всё это — в 📤 файлах
follow_signals / follow_his и на экране 👣.

Ставки 15m пишутся как стратегия follow15 (у окна 15m тот же старт, что у окна 5m, а ставка — одна на окно и
стратегию); на экране и в итогах они вместе со ставками 5m.

🛡 Защита (src/follow_guard.py): сигнал раньше чем за 50 с до конца (до начала 60-секундной средней и первые 10 с
после) — 🪜 сначала 25% ставки, остаток через 10 с, если цена удержалась; 🛡 быстрый хедж по ценам бирж (по умолчанию
выключен). ⚡ Реальные ордера — готовые (предподписанные заранее, как у 🔒), соединение с биржей на участке сигналов
держится тёплым (prep).
"""
from __future__ import annotations
import asyncio
import logging
import re
import time
from dataclasses import dataclass

import httpx

from config import settings
from src import book_stream, follow_guard, market_discovery, runtime_state, storage, windows
from src import strategies as S

log = logging.getLogger("follow")

DATA_API = "https://data-api.polymarket.com"
STEP15 = 900
MATCH_SEC = 3.0          # его сделка из истории и сигнал из потока: время отличается не больше
MATCH_SIZE = 0.6         # … и размер
HIS_KEEP = 3000


@dataclass
class W15:
    asset: str
    start: int
    end: int
    slug: str
    up: str
    down: str


_w15: dict[str, W15] = {}
_w15_next_try: dict[str, float] = {}
_done: set = set()
_seen_his: set = set()
api: dict = {"last_ok": 0.0, "error": "", "polls": 0, "started": time.time()}
learned_info: dict = {"n": 0, "top": [], "ts": 0.0, "why": ""}       # последнее обучение почерка (для экрана 👣)


def reset() -> None:
    _w15.clear()
    _w15_next_try.clear()
    _done.clear()
    _seen_his.clear()
    api.update(last_ok=0.0, error="", polls=0, started=time.time())
    learned_info.update(n=0, top=[], ts=0.0, why="")
    follow_guard.reset()
    _presigned.clear()
    _warm_last["ts"] = 0.0


def _rs(key: str):
    return runtime_state.get(key)


def _csv_nums(text: str) -> list[float]:
    out = []
    for part in str(text or "").replace(";", ",").split(","):
        try:
            v = float(part.strip())
        except ValueError:
            continue
        if v > 0:
            out.append(v)
    return out


def sizes() -> list[float]:
    """Размеры его почерка: выученные из его последних сделок (режим «авто»), иначе — список follow_sizes."""
    if _rs("follow_auto"):
        learned = _csv_nums(_rs("follow_learned"))
        if learned:
            return learned
    return _csv_nums(_rs("follow_sizes"))


def sizes_text() -> str:
    learned = _csv_nums(_rs("follow_learned")) if _rs("follow_auto") else []
    if learned:
        n = learned_info.get("n") or 0
        return "авто: " + ",".join(f"{v:g}" for v in learned) + (f" (по его последним {n} сделкам)" if n else "")
    if _rs("follow_auto"):
        why = learned_info.get("why") or "его сделок пока мало"
        return f"авто, пока по списку: {','.join(f'{v:g}' for v in sizes())} ({why})"
    return "вручную (авто выключено): " + ",".join(f"{v:g}" for v in sizes())


def _roundness(n: int) -> int:
    return 3 if n % 100 == 0 else 2 if n % 10 == 0 else 1 if n % 5 == 0 else 0


def _round_n(v: float) -> int | None:
    n = round(v)
    return n if n >= settings.FOLLOW_LEARN_MIN_SIZE and abs(v - n) <= settings.FOLLOW_SIZE_TOL else None


def learn(now: float) -> tuple[list[int] | None, dict]:
    """Размеры из его последних сделок (наши монеты и рынки): N акций или на $N, встретившиеся ≥ FOLLOW_LEARN_MIN_COUNT
    раз среди FOLLOW_LEARN_LAST последних (не старше FOLLOW_LEARN_HOURS). (None, сводка) — сделок мало."""
    rows = [h for h in storage.fhis_rows(now - settings.FOLLOW_LEARN_HOURS * 3600)
            if h["tf"] in tfs() and (h["asset"] or "") in S.coins("follow") and h["size"] and h["price"]]
    rows = rows[-settings.FOLLOW_LEARN_LAST:]
    info = {"n": len(rows), "odd": 0, "top": []}
    if len(rows) < settings.FOLLOW_LEARN_MIN_TRADES:
        return None, info
    cnt: dict[int, int] = {}
    for h in rows:
        # N акций или на $N — какая запись ближе к целому (80.81 акции по 0.99 = $80.00, а не «81 акция»)
        # при равенстве (100 акций по 0.98 = ровно $98) — более «круглое» число: 100, а не 98
        forms = [(round(abs(v - round(v)), 2), -_roundness(round(v)), i, _round_n(v))
                 for i, v in enumerate((h["size"], h["size"] * h["price"]))]
        forms = [f for f in forms if f[3] is not None]
        if not forms:
            info["odd"] += 1
            continue
        n = min(forms)[3]
        cnt[n] = cnt.get(n, 0) + 1
    keep = sorted(n for n, c in cnt.items() if c >= settings.FOLLOW_LEARN_MIN_COUNT)
    info["top"] = sorted(cnt.items(), key=lambda kv: -kv[1])[:5]
    return (keep or None), info


async def update_learned(now: float) -> str | None:
    """Пересчитать почерк; если размеры сменились — сохранить и написать в Telegram. Возвращает текст уведомления."""
    if not _rs("follow_auto"):
        return None
    keep, info = learn(now)
    learned_info.update(n=info.get("n", 0), top=info.get("top", []), ts=now,
                        why="" if keep else f"его сделок за {settings.FOLLOW_LEARN_HOURS} ч: {info.get('n', 0)}, "
                                            f"нужно ≥{settings.FOLLOW_LEARN_MIN_TRADES}")
    if not keep:
        return None
    new = ",".join(str(n) for n in keep)
    old = str(_rs("follow_learned") or "")
    if new == old:
        return None
    runtime_state.set("follow_learned", new)
    text = (f"👣 Почерк hanbaoji888 обновлён по его последним {info['n']} сделкам: размеры {new} (акций или $)"
            + (f", было {old}" if old else "") + ".")
    if old:
        await S.notify(text)
    return text


def tfs() -> set:
    return {p.strip() for p in str(_rs("follow_tf") or "").split(",") if p.strip() in ("5m", "15m")}


def fingerprint(price: float, size: float) -> bool:
    """Размер его почерка: N акций или на $N (N из follow_sizes)."""
    tol = settings.FOLLOW_SIZE_TOL
    for n in sizes():
        if abs(size - n) <= tol or (price > 0 and abs(size * price - n) <= tol):
            return True
    return False


def strat_of(tf: str) -> str:
    return "follow15" if tf == "15m" else "follow"


def _window_of(token: str, now: float, p: str = "follow"):
    """(tf, окно) текущего окна 5m/15m монет стратегии p (👣 или ⛓), где есть этот токен; иначе (None, None)."""
    use = tfs()
    for asset in S.coins(p):
        if "5m" in use:
            w = windows.current(asset, now)
            if w is not None and token in (w.up, w.down):
                return "5m", w
        if "15m" in use:
            w = _w15.get(asset)
            if w is not None and token in (w.up, w.down) and w.start <= now <= w.end + 5:
                return "15m", w
    return None, None


def token_info(token: str, now: float, p: str = "follow") -> tuple | None:
    """(монета, tf, старт, конец, сторона, слаг) для токена текущего окна 5m/15m монет стратегии p; чужой — None."""
    tf, w = _window_of(token, now, p)
    if w is None:
        return None
    return w.asset, tf, w.start, w.end, "UP" if token == w.up else "DOWN", w.slug


def opposite(token: str, now: float, p: str = "follow") -> str | None:
    """Токен другой стороны того же окна (для 🛡 хеджа)."""
    _tf, w = _window_of(token, now, p)
    if w is None:
        return None
    return w.down if token == w.up else w.up


# --------------------------------------------------------- окна 15m ----

async def tick15(now: float | None = None) -> None:
    """Текущее окно 15m монет 👣 и ⛓: найти рынок, подписать стакан (и поток сделок), старое — отписать."""
    now = time.time() if now is None else now
    if "15m" not in tfs():
        return
    assets = sorted({a for p in ("follow", "followc") if S.on(p) for a in S.coins(p)})
    for asset in assets:
        start = int(now // STEP15 * STEP15)
        w = _w15.get(asset)
        if w is not None and w.start == start:
            continue
        if now < _w15_next_try.get(asset, 0):
            continue
        try:
            toks = await market_discovery.get_window_tokens(asset, "15m", start)
        except Exception as exc:  # noqa: BLE001
            toks = None
            log.debug("15m %s: %s", asset, exc)
        if not toks:
            _w15_next_try[asset] = now + 10
            continue
        old = _w15.get(asset)
        _w15[asset] = W15(asset, start, start + STEP15, f"{asset}-updown-15m-{start}", toks[0], toks[1])
        book_stream.subscribe([toks[0], toks[1]], lane=f"{asset}:15m")
        if old is not None:
            asyncio.get_running_loop().call_later(30, book_stream.unsubscribe, [old.up, old.down])


# ----------------------------------------------------------- сигналы ----

def on_trade(msg: dict, recv_ms: int | None = None) -> None:
    """Слушатель потока сделок (book_stream): сделка его почерка в окне 👣 → сигнал."""
    if not S.on("follow"):
        return
    token = str(msg.get("asset_id") or "")
    now = time.time()
    info = token_info(token, now)
    if info is None:
        return
    try:
        price, size = float(msg.get("price")), float(msg.get("size"))
    except (TypeError, ValueError):
        return
    side = str(msg.get("side") or "").upper()
    t_left = info[3] - now
    pmin, pmax = S.price_range("follow")
    if (not float(_rs("follow_to")) - 1e-9 <= t_left <= float(_rs("follow_from")) + 1e-9
            or not pmin - 0.011 <= price <= pmax + 0.005 or not fingerprint(price, size)):
        return
    try:
        trade_ts = float(msg.get("timestamp")) / 1000.0
    except (TypeError, ValueError):
        trade_ts = now
    # SELL тоже пишем (без ставки): по проверке с его историей будет видно, чью сторону показывает поток
    S._spawn(on_candidate(info, token, price, size, trade_ts, now, trade_side=side or "?"))


SKIP_MARK = "⏭"


def skip_zone(t_left: float) -> bool:
    """⏭ Первый сигнал окна за follow_skip_to…follow_skip_from с до конца — окно пропускаем (0 и 0 — выключено)."""
    hi, lo = float(_rs("follow_skip_from") or 0), float(_rs("follow_skip_to") or 0)
    return hi > lo and lo - 1e-9 <= t_left < hi - 1e-9


def skip_text() -> str:
    hi, lo = int(_rs("follow_skip_from") or 0), int(_rs("follow_skip_to") or 0)
    return f"участок {lo}–{hi} с" if hi > lo else "выключен"


def _mark_done(key: tuple) -> None:
    _done.add(key)
    if len(_done) > 5000:
        _done.clear()
        _done.add(key)


async def on_candidate(info: tuple, token: str, price: float, size: float, trade_ts: float, now: float,
                       trade_side: str = "BUY") -> int:
    asset, tf, start, end, side, slug = info
    t_left = end - now
    key = (tf, asset, start)
    st, _why = S.lock_state(asset, start, end, now)
    leader = st["side"] if st else ""
    ask = book_stream.best_ask(token)
    pmax = S.price_range("follow")[1]
    action, tid = "", None
    if trade_side != "BUY":
        action = f"сделка {trade_side} — не ставим"
    elif key in _done:
        action = "повтор в окне"
    elif skip_zone(t_left):
        _mark_done(key)                     # окно целиком: повторный вход ближе к концу на архиве тоже в минусе
        action = f"{SKIP_MARK} пропуск окна: первый сигнал за {t_left:.0f} с ({skip_text()})"
    elif _rs("follow_lead") and leader and leader != side:
        action = "против лидера по формуле"
    elif ask is None or float(ask) > pmax + 1e-9:
        action = f"нет продавца ≤{pmax:.2f}"
    else:
        _mark_done(key)
        tid = _bet(info, token, float(ask), t_left, now, leader, st, price, size)
        action = "ставка" if tid else "ставка: мало объёма"
    return storage.fsig_log(ts=now, trade_ts=trade_ts, asset=asset, tf=tf, start_ts=start, side=side, token_id=token,
                            price=price, size=size, t_left=round(t_left, 2), leader=leader,
                            gap_pct=round(st["gap_pct"], 5) if st else None, ask=ask, action=action, trade_id=tid)


def _bet(info: tuple, token: str, ask: float, t_left: float, now: float, leader: str, st: dict | None,
         his_price: float, his_size: float) -> int | None:
    asset, tf, start, end, side, slug = info
    p = strat_of(tf)
    cap = round(S.price_range("follow")[1], 2)
    usdc = S.order_usdc("follow", cap)
    first, rest = follow_guard.plan(usdc, cap, t_left)       # 🪜 сигнал до начала средней — сначала часть ставки
    note = (f"сделка его почерка: {his_size:g} акций по {his_price:.3f} за {t_left:.1f} с до конца; лидер по формуле "
            f"{leader or '?'}" + (f"; 🪜 сразу ${first:.2f}, остаток ${rest:.2f} — через "
                                  f"{runtime_state.get('follow_split_wait'):g} с" if rest > 0 else ""))
    base = dict(ts=int(now), strategy=p, asset=asset, tf=tf, start_ts=start, end_ts=end, slug=slug, side=side,
                token_id=token, t_left=round(t_left, 2), price_now=st["price_now"] if st else None,
                strike=round(st["k"], 8) if st else None, dist_pct=round(st["gap_pct"], 5) if st else None,
                dist_atr=None, mom_pct=None, ask=ask, plan_rest=rest if rest > 0 else None)
    guard = dict(opp=opposite(token, now), k=st["k"] if st else None, rest=rest)
    if S.live("follow") and not storage.trade_exists(p, asset, start, dry_run=False) and S.live_blocked(now) is None:
        S._spawn(_live(base, token, cap, first, note, guard))
    price, spent = S.dry_fill(token, cap, first)
    if price is None or spent < S.MIN_TRADE_USDC:
        return None
    fee = S.fee_for(asset, tf, spent, price)
    tid = storage.trade_log(**base, price=price, size_usdc=spent, shares=round(spent / price, 4),
                            fee_usdc=fee, dry_run=1, status="DRY", note=note[:300])
    if tid:
        follow_guard.track(dry=True, row_id=tid, strategy=p, asset=asset, tf=tf, start=start, end=end, side=side,
                           token=token, opp=guard["opp"], k=guard["k"], shares=spent / price, spent=spent, fee=fee,
                           rest=rest, now=now)
    return tid


async def send_buy(token: str, cap: float, usdc: float, asset: str, tries: int = 2):
    """Реальная покупка FAK по ≤cap на usdc: сначала готовым (предподписанным) ордером, если он есть в пуле, иначе
    обычной отправкой; до tries попыток (стакан быстро пустеет). → (got из _parse_buy или None, причина, пути)."""
    from src import polymarket_client, presign
    got, last, paths = None, "", []
    force_normal = False
    i = 0
    while i < tries:
        meta = {"path": ""}
        try:
            resp, sent = await S._lock_send(token, cap, usdc, meta, force_normal, use_presign=settings.FOLLOW_PRESIGN)
            paths.append(meta["path"] or "?")
            got = S._parse_buy(resp, sent, cap)
            if got:
                break
            last = f"не исполнился по ≤{cap:.2f}"
        except Exception as exc:  # noqa: BLE001
            paths.append(meta["path"] or "?")
            text = f"{exc}".lower()
            if polymarket_client.is_no_fill_error(exc):
                last = f"не исполнился по ≤{cap:.2f}"
            elif polymarket_client.is_pause_error(exc):      # ⏸ пауза биржи — не поломка предподписи, повторять нечего
                last = "⏸ биржа на паузе"
                await S._pause_note(exc)
                break
            elif meta["path"] == "presigned" and not force_normal:
                # готовый ордер не приняли: «allowance» — обычная отправка сама выдаст разрешение; иначе предподпись
                # выключаем (как у 🔒). Повтор — сразу и обычной отправкой, попытка не считается.
                if "allowance" not in text and not any(m in text for m in S._MONEY_MARKERS):
                    presign.disable(f"ошибка отправки готового ордера: {exc}")
                force_normal = True
                continue
            else:
                last = f"ошибка: {exc}"[:200]
                if polymarket_client.is_fatal_error(exc) or any(m in text for m in S._MONEY_MARKERS):
                    await S._notify_error("follow", asset, exc)
                    break
        i += 1
        if i < tries:
            await asyncio.sleep(0.2)
    return got, last, paths


# ------------------------------------------------- ⚡ скорость 👣 ----

_presigned: set = set()
_warm_last = {"ts": 0.0}


def _current_windows(now: float) -> list:
    """(tf, окно) текущих окон 👣 по всем её монетам."""
    out = []
    use = tfs()
    for asset in S.coins("follow"):
        if "5m" in use:
            w = windows.current(asset, now)
            if w is not None:
                out.append(("5m", w))
        if "15m" in use:
            w = _w15.get(asset)
            if w is not None and w.start <= now < w.end:
                out.append(("15m", w))
    return out


def prep(now: float | None = None) -> None:
    """За FOLLOW_PRESIGN_LEAD_SEC до участка сигналов 👣 — подписать ордера по обоим токенам окна на все суммы, которые
    могут понадобиться (вся ставка, первая часть 🪜, остаток 🪜); на участке — держать соединение с биржей тёплым
    (лёгкий подписанный запрос раз в FOLLOW_WARM_EVERY_SEC с: само соединение живёт 30 с без запросов)."""
    from src import presign
    now = time.time() if now is None else now
    if not S.live("follow"):
        return
    hi, lo = float(runtime_state.get("follow_from")), float(runtime_state.get("follow_to"))
    near = [(tf, w) for tf, w in _current_windows(now)
            if lo - 1e-9 <= w.end - now <= hi + settings.FOLLOW_PRESIGN_LEAD_SEC + 1e-9]
    if not near or S.live_blocked(now) is not None:         # дневной стоп считается по базе — только у участка
        return
    in_zone = None
    for tf, w in near:
        in_zone = in_zone or w.up
        key = (tf, w.asset, w.start)
        if key in _presigned or not settings.FOLLOW_PRESIGN or not presign.status["enabled"]:
            continue
        _presigned.add(key)
        if len(_presigned) > 5000:
            _presigned.clear()
            _presigned.add(key)
        cap = round(S.price_range("follow")[1], 2)
        usdc = S.order_usdc("follow", cap)
        first, rest = follow_guard.plan(usdc, cap, hi)          # суммы 🪜 — как для сигнала в зоне деления
        wants = sorted({round(usdc, 2)} | ({round(first, 2), round(rest, 2)} if rest > 0 else set()))
        S._spawn(_presign_job([w.up, w.down], cap, wants, w.end))
    every = settings.FOLLOW_WARM_EVERY_SEC
    if in_zone and every > 0 and now - _warm_last["ts"] >= every:
        _warm_last["ts"] = now
        S._spawn(S._warm(in_zone))


async def _presign_job(tokens: list, cap: float, wants: list, end_ts: int) -> None:
    from src import presign
    for want in wants:
        await presign.prepare(tokens, cap, want, 1, end_ts)


async def prep_loop() -> None:
    from src import presign
    last_trim = 0.0
    while True:
        try:
            prep()
            now = time.time()
            if now - last_trim >= 60:                  # готовые ордера закончившихся окон — выбросить (если 🔒 выключен,
                last_trim = now                         # его цикл этого не сделает)
                presign.trim(now)
        except Exception as exc:  # noqa: BLE001
            log.debug("follow prep: %s", exc)
        await asyncio.sleep(1.0)


async def _live(base: dict, token: str, cap: float, usdc: float, note: str, guard: dict | None = None) -> None:
    """Реальная покупка 👣: FAK по ≤cap, до 2 попыток (стакан быстро пустеет). Купилось — ставку берёт под 🛡 защиту
    (остаток при входе частями, хедж)."""
    t0 = time.monotonic()
    got, last, paths = await send_buy(token, cap, usdc, base["asset"])
    lat = (time.monotonic() - t0) * 1000
    how = "готовый ордер" if paths and paths[-1] == "presigned" else "обычная отправка"
    if not got:
        storage.trade_log(**base, price=None, size_usdc=0.0, shares=0.0, fee_usdc=0.0, dry_run=0, status="SKIP_NOFILL",
                          note=(f"{last}; {lat:.0f} мс ({' → '.join(paths) or '—'}); " + note)[:300])
        return
    spent, shares, oid, status = got
    price = round(spent / shares, 4) if shares else cap
    fee = S.fee_for(base["asset"], base["tf"], spent, price)
    tid = storage.trade_log(**base, price=price, size_usdc=round(spent, 2), shares=round(shares, 4),
                            fee_usdc=fee, dry_run=0, status=status or "matched",
                            order_id=oid, note=(f"{lat:.0f} мс, {how}; " + note)[:300])
    if tid and guard:
        follow_guard.track(dry=False, row_id=tid, strategy=base["strategy"], asset=base["asset"], tf=base["tf"],
                           start=base["start_ts"], end=base["end_ts"], side=base["side"], token=token,
                           opp=guard.get("opp"), k=guard.get("k"), shares=shares, spent=spent, fee=fee,
                           rest=guard.get("rest") or 0.0, now=time.time())
    flip = await flip_check("follow", base, tid, token, (guard or {}).get("opp"), spent, shares)
    S._spawn(S.refresh_bank(force=True))
    rest = (guard or {}).get("rest") or 0.0
    await S.notify(f"✅ 👣 След {base['asset'].upper()} {base['tf']}: {base['side']} ${spent:.2f} по {price:.3f} "
                   f"за {base['t_left']:.0f} с до конца ({lat:.0f} мс)"
                   + (f"; 🪜 остаток ${rest:.2f} — через {runtime_state.get('follow_split_wait'):g} с, если цена "
                      f"удержится" if rest > 0 else ""))
    if flip:
        await S.notify(flip)


async def flip_check(p: str, base: dict, tid, token: str, opp: str | None, spent: float, shares: float) -> str | None:
    """🛡 Переворот (src/flip_guard.py) для 👣 и ⛓: купилось намного дешевле ask сигнала — сразу другая сторона."""
    from src import flip_guard
    try:
        return await flip_guard.check(p, asset=base["asset"], tf=base["tf"], row_id=tid, token=token, opp=opp,
                                      side=base["side"], sig_ask=base.get("ask"), spent=spent, shares=shares,
                                      end_ts=base["end_ts"])
    except Exception as exc:  # noqa: BLE001
        log.warning("🛡 переворот %s: %s", p, exc)
        return None


# ------------------------------------------- его сделки из истории ----

def _tf_start(slug: str) -> tuple[str | None, int | None]:
    parts = str(slug or "").split("-")
    try:
        if len(parts) >= 4 and parts[1] == "updown":
            return parts[2], int(parts[3])
    except ValueError:
        pass
    return None, None


TRADES_PATH = "/v2/trades"     # старый /trades с 10.12.2026 отвечает 410 Gone


async def fetch_his(limit: int = 100) -> list[dict]:
    """Его последние сделки: GET data-api /v2/trades?user=…&limit=… → {"data": [...], "pagination": {...}}."""
    async with httpx.AsyncClient(timeout=10, headers={"User-Agent": "Mozilla/5.0"}) as client:
        r = await client.get(f"{DATA_API}{TRADES_PATH}", params={"user": settings.FOLLOW_WALLET, "limit": limit})
        r.raise_for_status()
        data = r.json()
    return data if isinstance(data, list) else (data.get("data") or [])


def _ts(v) -> float | None:
    """Время сделки из истории: секунды, миллисекунды или ISO-строка."""
    if v is None:
        return None
    try:
        x = float(v)
        return x / 1000.0 if x > 1e12 else x
    except (TypeError, ValueError):
        pass
    try:
        from datetime import datetime
        return datetime.fromisoformat(str(v).replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None


def ingest_his(trades: list[dict], now: float) -> int:
    """Его сделки из истории → follow_his; сопоставить с сигналами. Возвращает, сколько новых."""
    new = 0
    for t in trades:
        ts = _ts(t.get("timestamp"))
        try:
            price, size = float(t.get("price")), float(t.get("size"))
        except (TypeError, ValueError):
            continue
        if ts is None:
            continue
        token = str(t.get("token_id") or t.get("asset") or "")              # v2: token_id, старый: asset
        tx = str(t.get("transaction_hash") or t.get("transactionHash") or "")
        k = (tx, token, round(size, 4), round(price, 4), round(ts))
        if k in _seen_his:
            continue
        _seen_his.add(k)
        if len(_seen_his) > HIS_KEEP:
            _seen_his.clear()
            _seen_his.add(k)
        slug = str(t.get("slug") or t.get("event_slug") or t.get("eventSlug") or "")
        tf, start = _tf_start(slug)
        dur = {"5m": 300, "15m": 900, "4h": 14400}.get(tf or "", 0)
        fresh = ts >= api["started"] - 5
        side = str(t.get("outcome") or "").upper()
        rid = storage.fhis_add(trade_ts=ts, seen_ts=now, delay_sec=round(now - ts, 1) if fresh else None,
                               asset=slug.split("-")[0] if slug else None, tf=tf, start_ts=start, slug=slug,
                               side=side if side in ("UP", "DOWN") else str(t.get("side") or ""), token_id=token,
                               price=price, size=size, tx=tx, t_left=round(start + dur - ts, 1) if start and dur else None)
        if rid is None:
            continue
        new += 1
        sig = storage.fsig_rows(ts - 120, None, "token_id = ? AND confirmed IS NOT 1", (token,))
        best = None
        for s in sig:
            if abs((s["trade_ts"] or s["ts"]) - ts) <= MATCH_SEC and abs((s["size"] or 0) - size) <= MATCH_SIZE:
                if best is None or abs((s["trade_ts"] or s["ts"]) - ts) < abs((best["trade_ts"] or best["ts"]) - ts):
                    best = s
        if best is not None:
            storage.fsig_update(best["id"], confirmed=1, his_id=rid)
            storage.fhis_update(rid, signal_id=best["id"])
    # сигналы, которым так и не нашлось его сделки, — «не он»
    old = storage.fsig_rows(0, now - settings.FOLLOW_CONFIRM_WAIT_SEC, "confirmed IS NULL")
    for s in old:
        if api["last_ok"] and api["last_ok"] >= s["ts"] + settings.FOLLOW_CONFIRM_WAIT_SEC - 1:
            storage.fsig_update(s["id"], confirmed=0)
    return new


async def api_loop() -> None:
    try:                                          # почерк — сразу по сохранённой истории, не ждать его новой сделки
        await update_learned(time.time())
    except Exception as exc:  # noqa: BLE001
        log.debug("follow learn: %s", exc)
    while True:
        await asyncio.sleep(settings.FOLLOW_POLL_SEC)
        if not (S.on("follow") or S.on("followc")):      # история нужна и ⛓ — для 🧾 сверки с блокчейном
            continue
        try:
            trades = await fetch_his()
            api.update(last_ok=time.time(), error="", polls=api["polls"] + 1)
            if ingest_his(trades, time.time()) or not _rs("follow_learned"):
                await update_learned(time.time())
        except Exception as exc:  # noqa: BLE001
            api["error"] = f"{exc}"[:150]
            log.debug("follow api: %s", exc)


async def loop15() -> None:
    while True:
        try:
            await tick15()
        except Exception as exc:  # noqa: BLE001
            log.debug("follow 15m: %s", exc)
        await asyncio.sleep(2)


async def run_forever() -> None:
    book_stream.add_trade_listener(on_trade)
    await asyncio.gather(api_loop(), loop15(), follow_guard.run_forever(), prep_loop())


# ------------------------------------------------------------ сводка ----

def _median(xs: list) -> float | None:
    xs = sorted(x for x in xs if x is not None)
    return xs[len(xs) // 2] if xs else None


def db_outcome(asset: str, tf: str, start: int) -> str | None:
    """Исход окна по базе, без сети. 5m — официальный. 15m — по средним Chainlink из окон 5m: цена старта — средняя
    за 60 с до старта окна 5m с тем же началом, итог — средняя последних 60 с окна 5m, которое кончается вместе с 15m
    (на выгрузке 10–12.12 совпало 44 из 44)."""
    if tf == "5m":
        return storage.window_outcome(asset, start)
    if tf != "15m":
        return None
    a, b = storage.window_get(asset, start), storage.window_get(asset, start + STEP15 - 300)
    if not a or not b or a.get("k_twap") is None or b.get("end_twap") is None:
        return None
    return "UP" if float(b["end_twap"]) >= float(a["k_twap"]) else "DOWN"


def skip_lines(since_ts: float = 0, until_ts: float | None = None) -> list[str]:
    """⏭ Пропущенные окна и чем бы кончились: ставка как сейчас, на сторону сигнала, по ask в момент сигнала."""
    rows = [s for s in storage.fsig_rows(since_ts, until_ts) if str(s["action"] or "").startswith(SKIP_MARK)]
    if not rows:
        return []
    usdc = order_usdc_now()
    won = lost = unknown = 0
    plus = minus = 0.0
    for s in rows:
        asset = s["asset"] or "btc"
        o = db_outcome(asset, s["tf"], int(s["start_ts"]))
        p = float(s["ask"] or s["price"] or 0)
        if o is None or not 0 < p < 1:
            unknown += 1
            continue
        fee = S.fee_for(asset, s["tf"], usdc, p)
        if o == s["side"]:
            won += 1
            plus += usdc / p - usdc - fee
        else:
            lost += 1
            minus += usdc + fee
    line = f"{SKIP_MARK} Пропущено окон ({skip_text()}): {len(rows)}"
    if won or lost:
        line += (f" — по ${usdc:g} выиграли бы {won} (+${plus:.2f}), проиграли бы {lost} (−${minus:.2f}): "
                 f"пропуск {'сберёг' if minus >= plus else 'стоил'} ${abs(minus - plus):.2f}")
    if unknown:
        line += f"; итог ещё неизвестен: {unknown}"
    return [line]


def order_usdc_now() -> float:
    return S.order_usdc("follow", round(S.price_range("follow")[1], 2))


def lines(since_ts: float = 0, until_ts: float | None = None) -> list[str]:
    out = []
    sig = storage.fsig_rows(since_ts, until_ts)
    if sig:
        yes = sum(1 for s in sig if s["confirmed"] == 1)
        no = sum(1 for s in sig if s["confirmed"] == 0)
        wait = len(sig) - yes - no
        out.append(f"Сигналов его почерка: {len(sig)} — это он: {yes}, не он: {no}, ждут проверки: {wait}"
                   + (f" (точность {yes / (yes + no) * 100:.0f}%)" if yes + no else ""))
        bets = {}
        for s in sig:
            if s["trade_id"]:
                bets.setdefault(s["confirmed"], []).append(s["trade_id"])
        trades = {t["id"]: t for t in storage.trades_since(int(since_ts), "follow")}
        for flag, name in ((1, "по его сделкам"), (0, "по чужим")):
            ts = [trades[i] for i in bets.get(flag, []) if i in trades and trades[i]["outcome"]]
            if ts:
                w = sum(1 for t in ts if t["outcome"] == t["side"])
                pnl = sum(t["pnl_usdc"] or 0 for t in ts)
                out.append(f"  тест-ставки {name}: {len(ts)}, выигр. {w}, {pnl:+.2f} $")
    out += skip_lines(since_ts, until_ts)
    his = [h for h in storage.fhis_rows(max(since_ts, api["started"] - 5), until_ts)
           if h["tf"] in tfs() and (h["asset"] or "") in S.coins("follow")
           and h["t_left"] is not None and float(_rs("follow_to")) <= h["t_left"] <= float(_rs("follow_from"))]
    if his:
        caught = sum(1 for h in his if h["signal_id"])
        d = _median([h["delay_sec"] for h in his])
        out.append(f"Его сделок в наших окнах: {len(his)}, поймано потоком: {caught} ({caught / len(his) * 100:.0f}%)"
                   + (f"; история отстаёт на ~{d:.0f} с" if d is not None else ""))
    keep, info = learn(time.time())
    if info["n"]:
        top = ", ".join(f"{n} ×{c}" for n, c in info["top"])
        out.append(f"Почерк ({sizes_text()}): по его последним {info['n']} сделкам — {top}"
                   + (f"; некруглых размеров: {info['odd']}" if info["odd"] else ""))
    if api["error"]:
        out.append(f"История его сделок: ошибка — {api['error']}")
    elif not api["last_ok"] and until_ts is None:
        out.append("История его сделок: ещё не загружалась (раз в "
                   f"{settings.FOLLOW_POLL_SEC} с)")
    speed = speed_line(since_ts, until_ts)
    if speed:
        out.append(speed)
    out += follow_guard.lines(since_ts, until_ts)
    return out


_LAT_RE = re.compile(r"^(\d+) мс(, (готовый ордер|обычная отправка))?;")


def speed_line(since_ts: float = 0, until_ts: float | None = None) -> str:
    """⚡ Скорость реальных ордеров 👣 за период: медиана от сигнала до ответа биржи, сколько дольше секунды и сколько
    ушло готовыми (предподписанными) ордерами."""
    lat, pre = [], 0
    for t in storage.trades_since(int(since_ts), "follow"):
        if t["dry_run"] or (until_ts is not None and t["ts"] >= until_ts) or not S._is_buy(t):
            continue
        m = _LAT_RE.match(t["note"] or "")
        if m:
            lat.append(int(m.group(1)))
            pre += m.group(3) == "готовый ордер"
    if not lat:
        return ""
    slow = sum(1 for x in lat if x > 1000)
    return (f"⚡ Реальные ордера: медиана {_median(lat):.0f} мс от сигнала до ответа биржи, дольше секунды — {slow} из "
            f"{len(lat)}; готовыми ордерами — {pre}")
