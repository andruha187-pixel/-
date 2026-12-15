"""
⛓ След-блокчейн (v3.3, стратегия followc) — те же входы кошелька hanbaoji888 (FOLLOW_WALLET), что у 👣, но без угадывания
по «почерку»: бот подписан на события его сделок прямо в блокчейне Polygon.

Зачем. Разбор 15.12: публичная история его сделок (data-api) приходит через ~3 мин, поэтому 👣 ставит по «сделкам его
почерка» в потоке биржи — а 370 из 453 таких сигналов оказались чужими сделками того же размера; 5 раз он сам стоял
против нас (все 5 — проигрыши, −$189). Когда сделка точно его, 👣 зарабатывал (+$123 на 116 сделках). В блокчейне же его
сделка видна почти сразу: время сделки в истории (это время блока) отстаёт от потока биржи на 0.6 с в медиане, 95% — до
1.5 с.

Как. WebSocket к узлу Polygon (POLYGON_WS_URL; по умолчанию публичный без ключа), подписка eth_subscribe("logs") на
событие OrderFilled бирж Polymarket (CHAIN_EXCHANGES: CTF Exchange V2 и Neg Risk V2 с 28.04.2026, плюс старые V1), где
maker (второй индексированный параметр) — его кошелёк. Это и его заявки-тейкеры (одно событие на весь ордер; taker =
сама биржа), и исполнения его лимитных заявок. Событие V2: side (0 — покупка, 1 — продажа), tokenId, makerAmountFilled,
takerAmountFilled, … (6 знаков); у покупки maker-сумма — его $, taker-сумма — акции.

Ставка. Его покупка токена текущего окна 5m/15m (монеты ⛓; рынки — как у 👣, «🕐 Рынки»), за followc_from–followc_to с до
конца, его цена в коридоре ⛓, сторона = лидер по формуле (если включено), ⏭ окна пропуска — как у 👣, ask ≤ потолка →
та же сторона. Одна ставка на окно. 🧪 тест — по живому стакану; 🔴 — FAK по ≤ потолка (+ 🛡 переворот, src/flip_guard.py).

Каждое его событие — строка follow_chain (📤 файлы): блок, время блока, tx, цена, размер, за сколько секунд до конца, на
сколько позже потока биржи пришло (ws_lag), что сделал бот. Связь проверяется раз в CHAIN_HEARTBEAT_SEC с запросом номера
блока; ответов нет дольше CHAIN_STALE_SEC — переподключение.

v3.3.1. В v3.3 подписка слушала только контракты бирж из документации, а крипто-рынки 5m/15m идут через другой контракт
(0xe3333700…6c00aa: 15.12 все 15 проверенных его сделок; ~60 событий OrderFilled в секунду против ~3 у контрактов из
документации) — ⛓ не видела ни одной его сделки. Теперь он в CHAIN_EXCHANGES, и два способа заметить такое сразу:
  🔎 проверка при подключении — его события за CHAIN_CHECK_MIN мин (2 ч) тем же фильтром (eth_getLogs), без ставок:
     видно, что подписка его сделки находит (строки «🔎 до подключения» в follow_chain);
  🧾 сверка с историей — раз в CHAIN_AUDIT_SEC его сделки из публичной истории (follow_his, ~3 мин опоздания) с
     подключения ищутся в follow_chain; нет — квитанция сделки из блокчейна: событие от контракта не из списка → контракт
     добавляется (chain_found, переживает рестарт), подписка обновляется, в Telegram — сообщение; из списка — подписка
     пропустила (обрыв связи?). Пропущенное — строка «🕳 пропущено подпиской» (без ставки).
Публичный узел без ключа требует список адресов в фильтре — подписаться «на все контракты» нельзя, поэтому сверка.
"""
from __future__ import annotations
import asyncio
import json
import logging
import time
from collections import deque
from urllib.parse import urlsplit

import httpx
import websockets

from config import settings
from src import book_stream, follow, runtime_state, storage
from src import strategies as S

log = logging.getLogger("chain")

# keccak256 сигнатур OrderFilled (сверено с хешами из документации индексаторов)
T_V1 = "0xd0a08e8c493f9c94f29311604c9de1b4e8c8d4c06bd0c789af57f2d65bfec0f6"  # (bytes32,address,address,uint256×5)
T_V2 = "0xd543adfd945773f1a62f74f0ee55a5e3b9b1a28262980ba90b1a89f2ea84d8ee"  # (bytes32,address,address,uint8,uint256×4,bytes32×2)
UNIT = 1_000_000
SUB_ID = 1
HB_ID0 = 100
WS_KEEP_SEC = 60
CHECK_MARK = "🔎 до подключения"            # строка проверки при подключении (событие до подписки; ставок нет)
MISS_MARK = "🕳 пропущено подпиской"        # строка сверки: сделка есть в истории, а подписка её не принесла
PAST_MARKS = (CHECK_MARK, MISS_MARK)
AUDIT_MAX_TX = 10            # квитанций за одну сверку
AUDIT_MIN_AGE = 30           # сделка из истории старше N с — её событие уже должно было прийти
BLK_KEEP = 2000
CHECK_MAX_BLOCKS = 9000      # узлы ограничивают диапазон eth_getLogs (часто 10 000 блоков)

state: dict = {"connected": False, "since": 0.0, "last_msg": 0.0, "block": None, "block_ts": 0.0, "events": 0,
               "buys": 0, "bets": 0, "reconnects": 0, "error": "", "sub": None, "run_since": 0.0, "check": {},
               "audit": {}, "found": []}
_done: set = set()
_ws_trades: deque = deque(maxlen=5000)       # (пришло, время сделки, токен, цена, размер) — поток биржи для замера
_audited: set = set()                        # tx, квитанции которых сверка уже смотрела
_blk_ts: dict = {}                           # номер блока → время блока
_conn: dict = {"ws": None}                   # текущее соединение (сверка закрывает его, чтобы переподписаться)


def reset() -> None:
    state.update(connected=False, since=0.0, last_msg=0.0, block=None, block_ts=0.0, events=0, buys=0, bets=0,
                 reconnects=0, error="", sub=None, run_since=0.0, check={}, audit={}, found=[])
    _done.clear()
    _ws_trades.clear()
    _audited.clear()
    _blk_ts.clear()
    _conn["ws"] = None


def _rs(key: str):
    return runtime_state.get(key)


# ------------------------------------------------------------ подписка ----

def addr_topic(addr: str) -> str:
    """Адрес → индексированный параметр события (32 байта, слева нули)."""
    return "0x" + str(addr or "").lower().replace("0x", "").rjust(64, "0")


def exchanges() -> list[str]:
    """Контракты биржи для фильтра: CHAIN_EXCHANGES + найденные сверкой (chain_found)."""
    both = f"{settings.CHAIN_EXCHANGES or ''},{_rs('chain_found') or ''}"
    return [a for a in runtime_state.addr_csv(both).split(",") if a]


def short(addr: str) -> str:
    a = str(addr or "")
    return f"{a[:10]}…{a[-6:]}" if len(a) == 42 else a


def log_filter(**extra) -> dict:
    """Фильтр событий: OrderFilled V1/V2 контрактов биржи, где maker — его кошелёк (+ fromBlock/toBlock для eth_getLogs)."""
    return {"address": exchanges(), "topics": [[T_V1, T_V2], None, addr_topic(settings.FOLLOW_WALLET)], **extra}


def sub_request(req_id: int = SUB_ID) -> dict:
    return {"jsonrpc": "2.0", "id": req_id, "method": "eth_subscribe", "params": ["logs", log_filter()]}


def rpc_url() -> str:
    """HTTP-адрес узла: POLYGON_RPC_URL, иначе POLYGON_WS_URL с https:// вместо wss:// (путь с ключом тот же)."""
    u = str(settings.POLYGON_RPC_URL or "").strip()
    if u:
        return u
    w = str(settings.POLYGON_WS_URL or "").strip()
    if w.startswith("wss://"):
        return "https://" + w[6:]
    if w.startswith("ws://"):
        return "http://" + w[5:]
    return w


async def rpc(method: str, params: list, timeout: float = 25.0):
    """Один запрос JSON-RPC к узлу по HTTP; ошибка узла — RuntimeError с его текстом."""
    async with httpx.AsyncClient(timeout=timeout) as client:
        r = await client.post(rpc_url(), json={"jsonrpc": "2.0", "id": 1, "method": method, "params": params})
        r.raise_for_status()
        msg = r.json()
    err = msg.get("error") if isinstance(msg, dict) else None
    if err:
        raise RuntimeError(f"{method}: {err.get('message') if isinstance(err, dict) else err}"[:200])
    return msg.get("result") if isinstance(msg, dict) else None


def mask_url(url: str) -> str:
    """Адрес узла для экрана — без ключа в пути/параметрах."""
    try:
        u = urlsplit(url or "")
    except ValueError:
        return "?"
    if not u.netloc:
        return "не задан"
    return f"{u.scheme}://{u.netloc}" + ("/…" if (u.path or "").strip("/") or u.query else "")


# -------------------------------------------------------------- событие ----

def _int(v) -> int:
    if isinstance(v, int):
        return v
    s = str(v or "0")
    return int(s, 16) if s.lower().startswith("0x") else int(s)


def _words(data: str) -> list[int]:
    h = str(data or "")
    h = h[2:] if h.startswith("0x") else h
    return [int(h[i:i + 64], 16) for i in range(0, len(h) - 63, 64)]


def decode(lg: dict) -> dict | None:
    """OrderFilled (V1 или V2), где maker — его кошелёк → {token, order_side, size, usdc, price, tx, log_index, block,
    exchange, role}; чужое / снятое при перестройке цепочки / битое — None."""
    if not isinstance(lg, dict) or lg.get("removed"):
        return None
    topics = [str(t).lower() for t in lg.get("topics") or []]
    if len(topics) < 4:
        return None
    if topics[2] != addr_topic(settings.FOLLOW_WALLET):
        return None
    w = _words(lg.get("data") or "")
    if topics[0] == T_V2 and len(w) >= 4:
        side, token, m_amt, t_amt = w[0], w[1], w[2], w[3]
        if side == 0:
            usdc, shares, order = m_amt, t_amt, "BUY"
        elif side == 1:
            shares, usdc, order = m_amt, t_amt, "SELL"
        else:
            return None
    elif topics[0] == T_V1 and len(w) >= 4:
        m_id, t_id, m_amt, t_amt = w[0], w[1], w[2], w[3]
        if m_id == 0:
            token, usdc, shares, order = t_id, m_amt, t_amt, "BUY"
        elif t_id == 0:
            token, shares, usdc, order = m_id, m_amt, t_amt, "SELL"
        else:
            return None
    else:
        return None
    if shares <= 0 or usdc <= 0:
        return None
    exch = str(lg.get("address") or "").lower()
    taker = "0x" + topics[3][-40:]
    return {"token": str(token), "order_side": order, "size": shares / UNIT, "usdc": usdc / UNIT,
            "price": usdc / shares, "tx": str(lg.get("transactionHash") or ""), "log_index": _int(lg.get("logIndex")),
            "block": _int(lg.get("blockNumber")), "exchange": exch, "role": "тейкер" if taker == exch else "мейкер"}


def log_ts(lg: dict) -> float | None:
    """Время блока события, если узел его прислал (blockTimestamp; publicnode присылает)."""
    v = lg.get("blockTimestamp") if isinstance(lg, dict) else None
    if v in (None, ""):
        return None
    try:
        return float(_int(v))
    except (TypeError, ValueError):
        return None


async def block_time(lg: dict) -> float | None:
    """Время блока: из события, иначе запросом блока (с запоминанием)."""
    ts = log_ts(lg)
    if ts is not None:
        return ts
    try:
        b = _int(lg.get("blockNumber"))
    except (TypeError, ValueError):
        return None
    if b in _blk_ts:
        return _blk_ts[b]
    try:
        blk = await rpc("eth_getBlockByNumber", [hex(b), False])
        ts = float(_int(blk["timestamp"]))
    except Exception as exc:  # noqa: BLE001
        log.debug("⛓ время блока %s: %s", b, exc)
        return None
    if len(_blk_ts) > BLK_KEEP:
        _blk_ts.clear()
    _blk_ts[b] = ts
    return ts


# ------------------------------------------------- поток биржи (замер) ----

def on_ws_trade(msg: dict, recv_ms: int | None = None) -> None:
    """Слушатель потока сделок биржи: запоминаем сделки по токенам окон ⛓ — чтобы мерить, насколько позже приходит
    то же событие из блокчейна."""
    if not S.on("followc"):
        return
    token = str(msg.get("asset_id") or "")
    now = time.time()
    if follow.token_info(token, now, "followc") is None:
        return
    try:
        price, size = float(msg.get("price")), float(msg.get("size"))
    except (TypeError, ValueError):
        return
    try:
        tts = float(msg.get("timestamp")) / 1000.0
    except (TypeError, ValueError):
        tts = now
    _ws_trades.append((now, tts, token, price, size))


def ws_lag(token: str, size: float, now: float) -> float | None:
    """На сколько секунд позже сделки в потоке биржи пришло событие из блокчейна (та же сделка: токен и размер)."""
    tol = max(0.05, 0.01 * size)
    for recv, tts, tok, _pr, sz in reversed(_ws_trades):
        if now - recv > WS_KEEP_SEC:
            break
        if tok == token and abs(sz - size) <= tol:
            return round(now - tts, 2)
    return None


# ----------------------------------------------------------- решение ----

async def on_log(lg: dict, now: float | None = None) -> int | None:
    """Событие из подписки → строка follow_chain (+ ставка ⛓, если всё сошлось). Возвращает id строки."""
    now = time.time() if now is None else now
    d = decode(lg)
    if d is None:
        return None
    state["events"] += 1
    row = dict(ts=now, block_ts=log_ts(lg), block=d["block"], tx=d["tx"], log_index=d["log_index"],
               exchange=d["exchange"], role=d["role"], order_side=d["order_side"], token_id=d["token"],
               price=round(d["price"], 4), size=round(d["size"], 4), ws_lag=ws_lag(d["token"], d["size"], now))
    info = follow.token_info(d["token"], now, "followc")
    if info is None:
        return _save_live(row, action="не окно ⛓ (другая монета или рынок)")
    asset, tf, start, end, side, slug = info
    t_left = end - now
    row.update(asset=asset, tf=tf, start_ts=start, side=side, t_left=round(t_left, 2))
    if d["order_side"] == "BUY":
        state["buys"] += 1
    action, tid, leader, ask = _decide(d, info, t_left, now)
    if tid:
        state["bets"] += 1
    return _save_live(row, leader=leader or None, ask=ask, action=action, trade_id=tid)


def _save_live(row: dict, **f) -> int | None:
    """Строка живого события; то же событие уже записала 🔎 проверка или 🧾 сверка (гонка при подключении) — дописать
    его живыми данными."""
    rid = storage.fchain_log(**row, **f)
    if rid is not None:
        return rid
    old = storage.fchain_find(row["tx"], row["log_index"])
    if old and str(old["action"] or "").startswith(PAST_MARKS):
        storage.fchain_update(old["id"], **{k: v for k, v in {**row, **f}.items() if k not in ("tx", "log_index")})
        return old["id"]
    return None


def _decide(d: dict, info: tuple, t_left: float, now: float) -> tuple[str, int | None, str, float | None]:
    asset, tf, start, end, side, slug = info
    key = (tf, asset, start)
    st, _why = S.lock_state(asset, start, end, now)
    leader = st["side"] if st else ""
    ask = book_stream.best_ask(d["token"])
    pmin, pmax = S.price_range("followc")
    hi, lo = float(_rs("followc_from")), float(_rs("followc_to"))
    if not S.on("followc"):
        return "⏸ ⛓ выключена", None, leader, ask
    if d["order_side"] != "BUY":
        return "его продажа — не ставим", None, leader, ask
    if key in _done:
        return "повтор в окне", None, leader, ask
    if not lo - 1e-9 <= t_left <= hi + 1e-9:
        return f"вне участка ⛓ ({t_left:.0f} с до конца)", None, leader, ask
    if not pmin - 0.011 <= d["price"] <= pmax + 0.005:
        return f"его цена {d['price']:.3f} вне {pmin:.2f}–{pmax:.2f}", None, leader, ask
    if follow.skip_zone(t_left):
        _mark(key)
        return f"{follow.SKIP_MARK} пропуск окна: первая его покупка за {t_left:.0f} с ({follow.skip_text()})", None, \
            leader, ask
    if _rs("followc_lead") and leader and leader != side:
        return "против лидера по формуле", None, leader, ask
    if ask is None or float(ask) > pmax + 1e-9:
        return f"нет продавца ≤{pmax:.2f}", None, leader, ask
    _mark(key)
    tid = _bet(info, d, float(ask), t_left, now, leader, st)
    return ("ставка" if tid else "ставка: мало объёма"), tid, leader, ask


def _mark(key: tuple) -> None:
    _done.add(key)
    if len(_done) > 5000:
        _done.clear()
        _done.add(key)


def strat_of(tf: str) -> str:
    return "followc15" if tf == "15m" else "followc"


def _bet(info: tuple, d: dict, ask: float, t_left: float, now: float, leader: str, st: dict | None) -> int | None:
    asset, tf, start, end, side, slug = info
    p = strat_of(tf)
    token = d["token"]
    cap = round(S.price_range("followc")[1], 2)
    usdc = S.order_usdc("followc", cap)
    lag = ws_lag(token, d["size"], now)
    note = (f"⛓ его покупка в блокчейне ({d['role']}): {d['size']:g} акций по {d['price']:.3f} за {t_left:.1f} с до "
            f"конца" + (f", позже потока биржи на {lag:.1f} с" if lag is not None else "")
            + f"; лидер по формуле {leader or '?'}")
    base = dict(ts=int(now), strategy=p, asset=asset, tf=tf, start_ts=start, end_ts=end, slug=slug, side=side,
                token_id=token, t_left=round(t_left, 2), price_now=st["price_now"] if st else None,
                strike=round(st["k"], 8) if st else None, dist_pct=round(st["gap_pct"], 5) if st else None,
                dist_atr=None, mom_pct=None, ask=ask)
    if S.live("followc") and not storage.trade_exists(p, asset, start, dry_run=False) and S.live_blocked(now) is None:
        S._spawn(_live(base, token, cap, usdc, note, follow.opposite(token, now, "followc")))
    price, spent = S.dry_fill(token, cap, usdc)
    if price is None or spent < S.MIN_TRADE_USDC:
        return None
    fee = S.fee_for(asset, tf, spent, price)
    return storage.trade_log(**base, price=price, size_usdc=spent, shares=round(spent / price, 4), fee_usdc=fee,
                             dry_run=1, status="DRY", note=note[:300])


async def _live(base: dict, token: str, cap: float, usdc: float, note: str, opp: str | None) -> None:
    """Реальная покупка ⛓: FAK по ≤ потолка (готовым ордером, если такой подписан для 👣 на ту же сумму, иначе обычной
    отправкой), до 2 попыток; купилось — 🛡 проверка переворота."""
    t0 = time.monotonic()
    got, last, paths = await follow.send_buy(token, cap, usdc, base["asset"])
    lat = (time.monotonic() - t0) * 1000
    how = "готовый ордер" if paths and paths[-1] == "presigned" else "обычная отправка"
    if not got:
        storage.trade_log(**base, price=None, size_usdc=0.0, shares=0.0, fee_usdc=0.0, dry_run=0, status="SKIP_NOFILL",
                          note=(f"{last}; {lat:.0f} мс ({' → '.join(paths) or '—'}); " + note)[:300])
        return
    spent, shares, oid, status = got
    price = round(spent / shares, 4) if shares else cap
    fee = S.fee_for(base["asset"], base["tf"], spent, price)
    tid = storage.trade_log(**base, price=price, size_usdc=round(spent, 2), shares=round(shares, 4), fee_usdc=fee,
                            dry_run=0, status=status or "matched", order_id=oid,
                            note=(f"{lat:.0f} мс, {how}; " + note)[:300])
    flip = await follow.flip_check("followc", base, tid, token, opp, spent, shares)
    S._spawn(S.refresh_bank(force=True))
    await S.notify(f"✅ ⛓ След-блокчейн {base['asset'].upper()} {base['tf']}: {base['side']} ${spent:.2f} по "
                   f"{price:.3f} за {base['t_left']:.0f} с до конца ({lat:.0f} мс)")
    if flip:
        await S.notify(flip)


# ------------------------------------------ 🔎 проверка и 🧾 сверка ----

def past_info(token: str, ts: float) -> tuple | None:
    """(монета, tf, старт, конец, сторона) прошлого события: текущее окно ⛓ или его сделка с этим токеном из истории."""
    info = follow.token_info(token, ts, "followc")
    if info is not None:
        return info[:5]
    h = storage.fhis_by_token(token)
    dur = {"5m": 300, "15m": 900, "4h": 14400}.get(str((h or {}).get("tf") or ""), 0)
    if h and h.get("start_ts") and dur:
        return h["asset"], h["tf"], int(h["start_ts"]), int(h["start_ts"]) + dur, h["side"]
    return None


def past_row(d: dict, ts: float | None, action: str, now: float) -> int | None:
    """Строка follow_chain для события, которое пришло не по подписке (ставок по таким нет)."""
    t = ts if ts is not None else now
    row = dict(ts=t, block_ts=ts, block=d["block"], tx=d["tx"], log_index=d["log_index"], exchange=d["exchange"],
               role=d["role"], order_side=d["order_side"], token_id=d["token"], price=round(d["price"], 4),
               size=round(d["size"], 4), action=action)
    pi = past_info(d["token"], t)
    if pi:
        asset, tf, start, end, side = pi
        row.update(asset=asset, tf=tf, start_ts=start, side=side, t_left=round(end - t, 2))
    return storage.fchain_log(**row)


async def check_recent(now: float | None = None) -> dict:
    """🔎 При подключении: его события за CHAIN_CHECK_MIN мин тем же фильтром, что у подписки (eth_getLogs). Без ставок —
    видно, что ⛓ его сделки находит; что было до подключения — строки «🔎 до подключения»."""
    now = time.time() if now is None else now
    mins = max(0, int(settings.CHAIN_CHECK_MIN))
    res = {"ts": now, "min": mins, "found": 0, "last_ts": None, "error": ""}
    if not mins:
        return res
    try:
        head = _int(await rpc("eth_blockNumber", []))
        span = min(CHECK_MAX_BLOCKS, mins * 60)                 # блок Polygon ~1.1 с: с запасом, лишнее — по времени
        logs = await rpc("eth_getLogs", [log_filter(fromBlock=hex(max(0, head - span)), toBlock=hex(head))])
    except Exception as exc:  # noqa: BLE001
        res["error"] = f"{exc}"[:150]
        state["check"] = res
        log.info("⛓ проверка при подключении: %s", exc)
        return res
    for lg in logs or []:
        d = decode(lg)
        if d is None:
            continue
        ts = await block_time(lg)
        if ts is not None and ts < now - mins * 60:
            continue
        res["found"] += 1
        if ts is not None and (res["last_ts"] is None or ts > res["last_ts"]):
            res["last_ts"] = ts
        past_row(d, ts, f"{CHECK_MARK}: проверка связи, без ставки", now)
    state["check"] = res
    return res


def _tally(txs: list[str], seen: dict) -> dict:
    """Сколько его сделок из истории: поймала подписка / догнала проверка при подключении / пропущено / ещё не ясно."""
    out = {"his": len(txs), "caught": 0, "filled": 0, "missed": 0, "open": 0}
    for t in txs:
        acts = seen.get(t, [])
        if any(not a.startswith(PAST_MARKS) for a in acts):
            out["caught"] += 1
        elif any(a.startswith(CHECK_MARK) for a in acts):
            out["filled"] += 1
        elif any(a.startswith(MISS_MARK) for a in acts):
            out["missed"] += 1
        else:
            out["open"] += 1
    return out


async def audit(now: float | None = None) -> dict:
    """🧾 Его сделки из публичной истории с подключения ⛓ — есть ли они в follow_chain. Нет — квитанция сделки: его
    OrderFilled от контракта не из списка → контракт в chain_found, переподписка, сообщение в Telegram; от контракта из
    списка → подписка пропустила (обрыв связи?). Пропущенное — строки «🕳 пропущено подпиской» (без ставки)."""
    now = time.time() if now is None else now
    res = {"ts": now, "error": "", "new": []}
    since = state["run_since"]
    if not since:
        return res
    his = [h for h in storage.fhis_rows(since) if h["tx"] and h["trade_ts"] <= now - AUDIT_MIN_AGE]
    when = {}
    for h in his:
        when.setdefault(str(h["tx"]).lower(), h["trade_ts"])
    txs = list(when)
    seen = storage.fchain_by_tx(since - 3600)
    known = set(exchanges())
    for tx in [t for t in txs if t not in seen and t not in _audited][:AUDIT_MAX_TX]:
        try:
            rc = await rpc("eth_getTransactionReceipt", [tx])
        except Exception as exc:  # noqa: BLE001
            res["error"] = f"{exc}"[:150]
            break
        if not rc:
            continue                                  # узел её ещё не видит — в следующую сверку
        _audited.add(tx)
        if len(_audited) > 5000:
            _audited.clear()
        for lg in rc.get("logs") or []:
            d = decode(lg)
            if d is None:
                continue
            ex = d["exchange"]
            if ex not in known:
                if ex not in res["new"]:
                    res["new"].append(ex)
                why = f"контракт {short(ex)} не был в подписке — добавлен"
            else:
                why = "контракт в подписке — обрыв связи?"
            ts = log_ts(lg)
            past_row(d, ts if ts is not None else when[tx], f"{MISS_MARK}: {why}", now)
    res.update(_tally(txs, storage.fchain_by_tx(since - 3600)))
    if res["new"]:
        runtime_state.set("chain_found", ",".join([*str(_rs("chain_found") or "").split(","), *res["new"]]))
        state["found"] = [*state["found"], *[a for a in res["new"] if a not in state["found"]]]
        await S.notify("⛓ Сверка с историей: его сделки шли через контракт биржи, которого не было в подписке — "
                       + ", ".join(res["new"]) + ". Добавил, переподписываюсь (адрес сохранён в базе).")
        await resubscribe("добавлен контракт " + ", ".join(short(a) for a in res["new"]))
    state["audit"] = res
    return res


async def resubscribe(why: str) -> None:
    """Закрыть соединение — цикл переподключится и подпишется на обновлённый список контрактов."""
    ws = _conn.get("ws")
    state["error"] = f"переподписка: {why}"
    if ws is not None:
        try:
            await ws.close()
        except Exception as exc:  # noqa: BLE001
            log.debug("⛓ закрыть соединение: %s", exc)


async def audit_loop() -> None:
    while True:
        every = int(settings.CHAIN_AUDIT_SEC)
        await asyncio.sleep(max(30, every) if every > 0 else 3600)
        if every <= 0 or not S.on("followc") or not state["run_since"]:
            continue
        try:
            await audit()
        except Exception as exc:  # noqa: BLE001
            state["audit"] = {**(state.get("audit") or {}), "ts": time.time(), "error": f"{exc}"[:150]}
            log.info("⛓ сверка: %s", exc)


# -------------------------------------------------------------- связь ----

async def _heartbeat(ws) -> None:
    """Раз в CHAIN_HEARTBEAT_SEC — номер блока (видно, что связь жива); долго тишина — закрыть, цикл переподключится."""
    i = HB_ID0
    while True:
        await ws.send(json.dumps({"jsonrpc": "2.0", "id": i, "method": "eth_blockNumber", "params": []}))
        i += 1
        await asyncio.sleep(max(1, settings.CHAIN_HEARTBEAT_SEC))
        if time.time() - state["last_msg"] > settings.CHAIN_STALE_SEC:
            state["error"] = f"узел молчит дольше {settings.CHAIN_STALE_SEC} с — переподключаюсь"
            await ws.close()
            return


async def handle_message(raw) -> None:
    now = time.time()
    state["last_msg"] = now
    try:
        msg = json.loads(raw)
    except (TypeError, ValueError):
        return
    if not isinstance(msg, dict):
        return
    if msg.get("method") == "eth_subscription":
        res = (msg.get("params") or {}).get("result")
        if isinstance(res, dict):
            await on_log(res, now)
        return
    mid = msg.get("id")
    if mid == SUB_ID:
        if msg.get("error"):
            raise RuntimeError(f"узел не принял подписку: {msg['error']}")
        state["sub"] = msg.get("result")
        return
    if isinstance(mid, int) and mid >= HB_ID0 and msg.get("result"):
        try:
            state["block"] = _int(msg["result"])
            state["block_ts"] = now
        except (TypeError, ValueError):
            pass


async def run_forever() -> None:
    book_stream.add_trade_listener(on_ws_trade)
    await asyncio.gather(_ws_loop(), audit_loop())


async def _ws_loop() -> None:
    backoff = 1.0
    while True:
        url = settings.POLYGON_WS_URL
        if not S.on("followc") or not url:
            state["connected"] = False
            await asyncio.sleep(5)
            continue
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=20, max_size=2 ** 22,
                                          open_timeout=15) as ws:
                state.update(connected=True, since=time.time(), last_msg=time.time(), error="")
                state["run_since"] = state["run_since"] or state["since"]
                _conn["ws"] = ws
                await ws.send(json.dumps(sub_request()))
                backoff = 1.0
                hb = asyncio.create_task(_heartbeat(ws))
                S._spawn(check_recent())
                try:
                    async for raw in ws:
                        await handle_message(raw)
                        if not S.on("followc"):
                            break
                finally:
                    hb.cancel()
                    _conn["ws"] = None
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            state["error"] = f"{exc}"[:200]
            log.info("⛓ узел Polygon: %s", exc)
        state["connected"] = False
        state["reconnects"] += 1
        await asyncio.sleep(backoff)
        backoff = min(60.0, backoff * 2)


# ------------------------------------------------------------ сводка ----

def _ago(ts: float, now: float) -> str:
    d = max(0.0, now - float(ts))
    if d < 90:
        return f"{d:.0f} с назад"
    if d < 5400:
        return f"{d / 60:.0f} мин назад"
    return f"{d / 3600:.1f} ч назад"


def status_line(now: float | None = None) -> str:
    now = time.time() if now is None else now
    url = mask_url(settings.POLYGON_WS_URL)
    if not S.on("followc"):
        return f"⛓ Узел Polygon: {url} — ⛓ выключена, не подключаюсь"
    if state["connected"]:
        blk = (f", блок {state['block']} ({now - state['block_ts']:.0f} с назад)" if state["block"] else "")
        sub = "" if state["sub"] else ", подписка ждёт ответа узла"
        return f"⛓ Узел Polygon: {url} — ✅ на связи{blk}{sub}"
    err = f": {state['error']}" if state["error"] else ""
    return f"⛓ Узел Polygon: {url} — ❌ нет связи{err} (переподключений {state['reconnects']})"


def contracts_line() -> str:
    ex = exchanges()
    found = [a for a in str(_rs("chain_found") or "").split(",") if a]
    return (f"Контракты биржи в подписке: {len(ex)}"
            + (f" (из них нашла сверка: {', '.join(short(a) for a in found)})" if found else ""))


def check_line(now: float | None = None) -> str | None:
    now = time.time() if now is None else now
    c = state.get("check") or {}
    if not c:
        return None
    head = f"🔎 Проверка при подключении ({_ago(c['ts'], now)})"
    if c.get("error"):
        return f"{head}: ошибка — {c['error']}"
    if not c.get("min"):
        return None
    span = f"{c['min'] // 60} ч" if c["min"] % 60 == 0 else f"{c['min']} мин"
    if c["found"]:
        last = f", последняя {_ago(c['last_ts'], now)}" if c.get("last_ts") else ""
        return f"{head}: за {span} нашла его сделок в блокчейне: {c['found']}{last} ✅ (по ним не ставим)"
    return f"{head}: за {span} его сделок в блокчейне нет — он мог не торговать"


def audit_line(now: float | None = None) -> str | None:
    now = time.time() if now is None else now
    every = int(settings.CHAIN_AUDIT_SEC)
    if every <= 0:
        return "🧾 Сверка с историей выключена (CHAIN_AUDIT_SEC=0)"
    a = state.get("audit") or {}
    if "his" not in a:
        if a.get("error"):
            return f"🧾 Сверка с историей ({_ago(a['ts'], now)}): ошибка — {a['error']}"
        return f"🧾 Сверка с историей — раз в {max(1, round(max(30, every) / 60))} мин, первая ещё не прошла" \
            if state["run_since"] else None
    head = f"🧾 Сверка с историей ({_ago(a['ts'], now)})"
    if not a["his"]:
        err = follow.api.get("error") or ""
        return f"{head}: " + (f"история сделок не грузится — {err}" if err else
                              "его сделок в истории с подключения пока нет")
    parts = [f"подписка поймала {a['caught']}"]
    if a["filled"]:
        parts.append(f"догнала проверка при подключении {a['filled']}")
    if a["missed"]:
        parts.append(f"❗ пропущено {a['missed']}")
    if a["open"]:
        parts.append(f"ещё проверяю {a['open']}")
    if a.get("error"):
        parts.append(f"ошибка — {a['error']}")
    ok = " ✅" if a["caught"] + a["filled"] == a["his"] else ""
    return f"{head}: его сделок с подключения {a['his']} — " + ", ".join(parts) + ok


def _past(r: dict) -> bool:
    return str(r.get("action") or "").startswith(PAST_MARKS)


def lines(since_ts: float = 0, until_ts: float | None = None) -> list[str]:
    now = time.time()
    rows = storage.fchain_rows(since_ts, until_ts)
    out = [status_line(now)]
    if until_ts is None:                                   # экран ⛓ (в дневном итоге — только цифры)
        out.append(contracts_line())
        out += [x for x in (check_line(now), audit_line(now)) if x]
    live = [r for r in rows if not _past(r)]
    past = [r for r in rows if _past(r)]
    if not live:
        out.append("Его сделок по подписке пока нет" + (" (с запуска)" if not since_ts else ""))
    else:
        buys = [r for r in live if r["order_side"] == "BUY" and r["asset"]]
        bets = [r for r in live if r["action"] == "ставка"]
        out.append(f"Его сделок из блокчейна: {len(live)} (покупок в окнах ⛓: {len(buys)}), ставок ⛓: {len(bets)}")
        late = sorted(r["ts"] - r["block_ts"] for r in live if r["block_ts"])
        if late:
            out.append(f"Приходят через {late[len(late) // 2]:.1f} с после блока (медиана, событий: {len(late)}; время "
                       f"блока — с точностью до секунды)")
        lags = sorted(r["ws_lag"] for r in live if r["ws_lag"] is not None)
        if lags:
            out.append(f"Позже потока биржи: медиана {lags[len(lags) // 2]:.1f} с, у 90% — до "
                       f"{lags[min(len(lags) - 1, int(len(lags) * 0.9))]:.1f} с (сделок: {len(lags)})")
        why: dict = {}
        for r in live:
            a = str(r["action"] or "")
            if a and a != "ставка" and r["order_side"] == "BUY" and r["asset"]:
                k = a.split(" (")[0].split(":")[0]
                why[k] = why.get(k, 0) + 1
        if why:
            out.append("Без ставки: " + ", ".join(f"{k} — {v}" for k, v in
                                                  sorted(why.items(), key=lambda kv: -kv[1])[:4]))
    if past:
        n_chk = sum(1 for r in past if str(r["action"]).startswith(CHECK_MARK))
        n_miss = len(past) - n_chk
        out.append(f"Не по подписке (без ставок): нашла проверка при подключении — {n_chk}"
                   + (f", ❗ пропущено подпиской (нашла сверка) — {n_miss}" if n_miss else ""))
    return out
