"""
⛓ След-блокчейн (v3.3, стратегия followc) — повтор входов кошелька hanbaoji888 (FOLLOW_WALLET): бот подписан на события
его сделок прямо в блокчейне Polygon.

Зачем. Публичная история его сделок (data-api) приходит через ~3 мин — для входа поздно, а угадывать их по размеру в потоке
биржи (так работал 👣 След, убран в v3.3.16) — ошибаться: 370 из 453 сигналов были чужими. В блокчейне его сделка видна
почти сразу: время блока отстаёт от потока биржи на 0.6 с в медиане, 95% — до 1.5 с.

Как. WebSocket к узлу Polygon (POLYGON_WS_URL; по умолчанию публичный без ключа), подписка eth_subscribe("logs") на
событие OrderFilled бирж Polymarket (CHAIN_EXCHANGES: CTF Exchange V2 и Neg Risk V2 с 28.04.2026, плюс старые V1), где
maker (второй индексированный параметр) — его кошелёк. Это и его заявки-тейкеры (одно событие на весь ордер; taker =
сама биржа), и исполнения его лимитных заявок. Событие V2: side (0 — покупка, 1 — продажа), tokenId, makerAmountFilled,
takerAmountFilled, … (6 знаков); у покупки maker-сумма — его $, taker-сумма — акции.

Ставка. Его покупка токена текущего окна 5m (монеты ⛓; окнами 15m он с 15.12 не торгует), за followc_from–followc_to с до
конца, его цена в коридоре ⛓, сторона = лидер по формуле (если включено), ⏭ пропуск окна (если включён), ask ≤ потолка →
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

v3.3.2. У пользователя 15.12 подписка за ~1.5 ч не принесла ни одной из 3 его сделок: соединение живо, номер блока идёт,
а события нет (сверка: «поймала 0, пропущено 3»). Свежая подписка тем же фильтром на том же узле приносит 100% событий —
бесплатный узел со временем молча теряет подписку. Поэтому три страховки:
  ⚡ опрос — в зоне ставок (за followc_from+10 … followc_to−1 с до конца окна) раз в CHAIN_POLL_SEC бот сам спрашивает
     новые блоки тем же фильтром (eth_getLogs по HTTP). Событие, которое опрос нашёл раньше подписки, сразу идёт в работу
     (ставка, если всё сошлось); одно событие решается один раз, кто бы его ни принёс (столбец src — кто был первым);
  переподписка — опрос нашёл его сделку, а подписка не принесла её за CHAIN_SUB_GRACE_SEC с → подписка мертва, заново;
  новые блоки — на том же соединении подписка newHeads (блок каждые ~1–2 с): не идут CHAIN_HEAD_STALE_SEC с —
     переподключение;
  обновление — раз в CHAIN_RESUB_SEC с новая подписка на том же соединении, старая снимается (узел мог молча «забыть»
     подписку, по которой событий нет по 30–60 мин).
Сбой разбора одного события больше не рвёт соединение (считается в «ошибок разбора»).

v3.3.16. Реальные ордера ⛓ — готовые: подписываются на подходе к участку (prepare), а не в момент его покупки, как раньше
(«обычная отправка»). Те же события ведут и ⛓ Разгон (src/roll.py) — отдельную стратегию со своим банком; подключение
работает, если включена хотя бы одна из двух.
"""
from __future__ import annotations
import asyncio
import json
import logging
import time
from collections import OrderedDict, deque
from urllib.parse import urlsplit

import httpx
import websockets

from config import settings
from src import book_stream, runtime_state, storage, wallet, windows
from src import strategies as S

log = logging.getLogger("chain")

# keccak256 сигнатур OrderFilled (сверено с хешами из документации индексаторов)
T_V1 = "0xd0a08e8c493f9c94f29311604c9de1b4e8c8d4c06bd0c789af57f2d65bfec0f6"  # (bytes32,address,address,uint256×5)
T_V2 = "0xd543adfd945773f1a62f74f0ee55a5e3b9b1a28262980ba90b1a89f2ea84d8ee"  # (bytes32,address,address,uint8,uint256×4,bytes32×2)
UNIT = 1_000_000
SUB_ID = 1
HEADS_ID = 3
UNSUB_ID = 4
HB_ID0 = 100
WS_KEEP_SEC = 60
CHECK_MARK = "🔎 до подключения"            # строка проверки при подключении (событие до подписки; ставок нет)
MISS_MARK = "🕳 пропущено подпиской"        # строка сверки: сделка есть в истории, а подписка её не принесла
PAST_MARKS = (CHECK_MARK, MISS_MARK)
AUDIT_MAX_TX = 10            # квитанций за одну сверку
AUDIT_MIN_AGE = 30           # сделка из истории старше N с — её событие уже должно было прийти
BLK_KEEP = 2000
CHECK_MAX_BLOCKS = 9000      # узлы ограничивают диапазон eth_getLogs (часто 10 000 блоков)
CHECK_TRIES = 3              # проверка при подключении: попыток (узел за балансировщиком иногда отвечает ошибкой)
CHECK_RETRY_SEC = 3.0
SRC_SUB = "подписка"         # кто принёс событие первым (столбец src)
SRC_POLL = "⚡ опрос"
SRC_CHECK = "🔎 проверка"
SRC_AUDIT = "🧾 сверка"
POLL_BACK = 3                # вход в зону: опрос начинает с head−3 (раньше зоны его сделки нам не нужны)
POLL_OVERLAP = 3             # каждый опрос повторяет 3 прошлых блока (узел за балансировщиком мог их ещё не знать)
SEEN_KEEP = 5000
PREP_EVERY_SEC = 20.0        # на участке: обновить соединение с биржей и дописать пул готовых ордеров
PREP_ORDERS = 2              # готовых на каждую сторону (столько же попыток у wallet.send_buy)
READY_TOL = 0.05             # ставка в % банка успела измениться не больше чем на столько — берём готовый ордер на прежнюю

state: dict = {"connected": False, "since": 0.0, "last_msg": 0.0, "block": None, "block_ts": 0.0, "events": 0,
               "buys": 0, "bets": 0, "reconnects": 0, "error": "", "sub": None, "run_since": 0.0, "check": {},
               "audit": {}, "found": [], "heads_sub": None, "heads_err": "", "head_ts": 0.0, "head_stale": 0,
               "sub_missed": 0, "errors": 0, "last_err": "", "first_sub": 0, "first_poll": 0, "sub_ts": 0.0,
               "refreshes": 0, "down_ts": 0.0, "last_drop": "",
               "poll_lead": deque(maxlen=500), "sub_lead": deque(maxlen=500)}
_done: set = set()
_ws_trades: deque = deque(maxlen=5000)       # (пришло, время сделки, токен, цена, размер) — поток биржи для замера
_audited: set = set()                        # tx, квитанции которых сверка уже смотрела
_blk_ts: dict = {}                           # номер блока → время блока
_conn: dict = {"ws": None}                   # текущее соединение (сверка закрывает его, чтобы переподписаться)
_http: dict = {"client": None}               # HTTP-клиент узла (держит соединение — опрос раз в 2 с)
_poll: dict = {"last": None, "ts": 0.0, "n": 0, "found": 0, "errors": 0, "error": "", "last_error": ""}
_seen: OrderedDict = OrderedDict()           # (tx, log_index) → [кто принёс первым, когда, второй уже был?]
_sub_got: set = set()                        # события, которые принесла подписка (хоть и позже опроса)
_prep: dict = {}                             # (монета, старт) → когда готовились и какие суммы уже подписаны


def reset() -> None:
    state.update(connected=False, since=0.0, last_msg=0.0, block=None, block_ts=0.0, events=0, buys=0, bets=0,
                 reconnects=0, error="", sub=None, run_since=0.0, check={}, audit={}, found=[], heads_sub=None,
                 heads_err="", head_ts=0.0, head_stale=0, sub_missed=0, errors=0, last_err="", first_sub=0,
                 first_poll=0, sub_ts=0.0, refreshes=0, down_ts=0.0, last_drop="")
    state["poll_lead"].clear()
    state["sub_lead"].clear()
    _done.clear()
    _ws_trades.clear()
    _audited.clear()
    _blk_ts.clear()
    _conn["ws"] = None
    _http["client"] = None
    _poll.update(last=None, ts=0.0, n=0, found=0, errors=0, error="", last_error="")
    _seen.clear()
    _sub_got.clear()
    _prep.clear()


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


def heads_request() -> dict:
    return {"jsonrpc": "2.0", "id": HEADS_ID, "method": "eth_subscribe", "params": ["newHeads"]}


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


async def _post(body, timeout: float):
    """POST на HTTP-адрес узла; клиент держит соединение (опрос раз в секунду без новой TLS-связи), после сбоя — новый."""
    client = _http["client"]
    if client is None or getattr(client, "is_closed", False):
        client = _http["client"] = httpx.AsyncClient(timeout=timeout)
    try:
        r = await client.post(rpc_url(), json=body, timeout=timeout)
        r.raise_for_status()
        return r.json()
    except Exception:
        _http["client"] = None
        try:
            await client.aclose()
        except Exception:  # noqa: BLE001
            pass
        raise


def _err_text(method: str, err) -> str:
    return f"{method}: {err.get('message') if isinstance(err, dict) else err}"[:200]


async def rpc_batch(calls: list[tuple[str, list]], timeout: float = 10.0) -> list:
    """Несколько вызовов одним HTTP-запросом (JSON-RPC batch) — ответы в порядке вызовов; ошибка любого — RuntimeError."""
    msg = await _post([{"jsonrpc": "2.0", "id": i + 1, "method": m, "params": p} for i, (m, p) in enumerate(calls)],
                      timeout)
    if not isinstance(msg, list):
        err = msg.get("error") if isinstance(msg, dict) else msg
        raise RuntimeError(_err_text("пакет запросов", err))
    by_id = {x.get("id"): x for x in msg if isinstance(x, dict)}
    out = []
    for i, (m, _p) in enumerate(calls):
        x = by_id.get(i + 1)
        if x is None:
            raise RuntimeError(f"{m}: нет ответа в пакете")
        if x.get("error"):
            raise RuntimeError(_err_text(m, x["error"]))
        out.append(x.get("result"))
    return out


async def rpc(method: str, params: list, timeout: float = 25.0):
    """Один запрос JSON-RPC к узлу по HTTP; ошибка узла — RuntimeError с его текстом."""
    msg = await _post({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}, timeout)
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

def active() -> bool:
    """События его сделок нужны ⛓ или ⛓ Разгону (src/roll.py)."""
    return S.on("followc") or S.on("roll")


def on_ws_trade(msg: dict, recv_ms: int | None = None) -> None:
    """Слушатель потока сделок биржи: запоминаем сделки по токенам окон ⛓ — чтобы мерить, насколько позже приходит
    то же событие из блокчейна. Только в зоне ставок (v3.3.16): в остальное время окна сделок много, а мерить нечего."""
    now = time.time()
    if not in_zone(now) or not active():
        return
    token = str(msg.get("asset_id") or "")
    if wallet.token_info(token, now, "followc") is None:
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


WS_MATCH_BEFORE = 20.0       # сделка в потоке биржи — не раньше чем за N с до блока (иначе это чужая того же размера)
WS_MATCH_AFTER = 1.5         # и не позже блока (+ округление времени блока до секунды)


def ws_lag(token: str, size: float, now: float, block_ts: float | None = None) -> float | None:
    """На сколько секунд позже сделки в потоке биржи пришло событие из блокчейна (та же сделка: токен и размер). Если
    известно время блока — сделку из потока ищем только рядом с ним: 15.12 «у 90% — до 56 с» были чужие сделки того
    же размера за минуту до его."""
    tol = max(0.05, 0.01 * size)
    lo, hi = ((block_ts - WS_MATCH_BEFORE, block_ts + WS_MATCH_AFTER) if block_ts is not None
              else (float("-inf"), float("inf")))
    for recv, tts, tok, _pr, sz in reversed(_ws_trades):
        if now - recv > WS_KEEP_SEC:
            break
        if tok == token and abs(sz - size) <= tol and lo <= tts <= hi:
            return round(now - tts, 2)
    return None


# ----------------------------------------------------------- решение ----

async def on_log(lg: dict, now: float | None = None, src: str = SRC_SUB) -> int | None:
    """Его событие (из подписки или ⚡ опроса) → строка follow_chain (+ ставка ⛓, если всё сошлось). Одно событие
    решается один раз: кто принёс вторым — только замер, кто был быстрее. Возвращает id строки."""
    now = time.time() if now is None else now
    d = decode(lg)
    if d is None:
        return None
    k = (d["tx"], d["log_index"])
    if src == SRC_SUB:
        _sub_got.add(k)
        if len(_sub_got) > SEEN_KEEP * 2:
            _sub_got.clear()
            _sub_got.add(k)
    first = _seen.get(k)
    if first is not None:
        if first[0] != src and not first[2]:               # замер «кто быстрее» — один раз на событие
            first[2] = True
            (state["poll_lead"] if first[0] == SRC_POLL else state["sub_lead"]).append(round(now - first[1], 2))
        return None
    _seen[k] = [src, now, False]
    while len(_seen) > SEEN_KEEP:
        _seen.popitem(last=False)
    state["first_poll" if src == SRC_POLL else "first_sub"] += 1
    if src == SRC_POLL and settings.CHAIN_SUB_GRACE_SEC > 0:
        S._spawn(_watch_sub(k, log_ts(lg)))
    state["events"] += 1
    row = dict(ts=now, block_ts=log_ts(lg), block=d["block"], tx=d["tx"], log_index=d["log_index"],
               exchange=d["exchange"], role=d["role"], order_side=d["order_side"], token_id=d["token"],
               price=round(d["price"], 4), size=round(d["size"], 4), ws_lag=ws_lag(d["token"], d["size"], now, log_ts(lg)),
               src=src)
    info = wallet.token_info(d["token"], now, "followc")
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
    if S.on("roll"):                                       # ⛓ Разгон — после ⛓ и ничего в ней не меняя
        try:
            from src import roll
            roll.on_buy(d, info, t_left, now, leader, ask, S.lock_state(asset, start, end, now)[0])
        except Exception as exc:  # noqa: BLE001
            log.warning("⛓ Разгон: %s", exc)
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
    if _rs("followc_skip") and wallet.skip_zone(t_left):
        _mark(key)
        return f"{wallet.SKIP_MARK} пропуск окна: первая его покупка за {t_left:.0f} с ({wallet.skip_text()})", None, \
            leader, ask
    if _rs("followc_lead") and leader and leader != side:
        return "против лидера по формуле", None, leader, ask
    if ask is None or float(ask) > pmax + 1e-9:
        return f"нет продавца ≤{pmax:.2f}", None, leader, ask
    if float(ask) < pmin - 0.011:
        # v3.3.4: его сторона уже дешевле диапазона — рынок ушёл после его покупки (15.12 тест-ставка по 0.622 вместо
        # его ~0.97): это уже не его «почти верная» ставка, а другая
        return f"рынок ушёл: его сторона по {float(ask):.2f} < {pmin:.2f}", None, leader, ask
    _mark(key)
    tid = _bet(info, d, float(ask), t_left, now, leader, st)
    return ("ставка" if tid else "ставка: мало объёма"), tid, leader, ask


def fits(d: dict, t_left: float, side: str, leader: str) -> str:
    """Условия ⛓ к его покупке без оглядки на то, включена ли ⛓ и ставила ли уже в этом окне (для ⛓ Разгона): участок, его
    цена, ⏭ пропуск, лидер. "" — подходит, иначе — почему нет."""
    pmin, pmax = S.price_range("followc")
    hi, lo = float(_rs("followc_from")), float(_rs("followc_to"))
    if not lo - 1e-9 <= t_left <= hi + 1e-9:
        return "вне участка ⛓"
    if not pmin - 0.011 <= d["price"] <= pmax + 0.005:
        return f"его цена вне {pmin:.2f}–{pmax:.2f}"
    if _rs("followc_skip") and wallet.skip_zone(t_left):
        return f"{wallet.SKIP_MARK} пропуск окна"
    if _rs("followc_lead") and leader and leader != side:
        return "против лидера по формуле"
    return ""


def _mark(key: tuple) -> None:
    _done.add(key)
    if len(_done) > 5000:
        _done.clear()
        _done.add(key)


def _bet(info: tuple, d: dict, ask: float, t_left: float, now: float, leader: str, st: dict | None) -> int | None:
    asset, tf, start, end, side, slug = info
    token = d["token"]
    cap = round(S.price_range("followc")[1], 2)
    usdc = S.order_usdc("followc", cap)
    lag = ws_lag(token, d["size"], now)
    note = (f"⛓ его покупка в блокчейне ({d['role']}): {d['size']:g} акций по {d['price']:.3f} за {t_left:.1f} с до "
            f"конца" + (f", позже потока биржи на {lag:.1f} с" if lag is not None else "")
            + f"; лидер по формуле {leader or '?'}")
    base = dict(ts=int(now), strategy="followc", asset=asset, tf=tf, start_ts=start, end_ts=end, slug=slug, side=side,
                token_id=token, t_left=round(t_left, 2), price_now=st["price_now"] if st else None,
                strike=round(st["k"], 8) if st else None, dist_pct=round(st["gap_pct"], 5) if st else None,
                dist_atr=None, mom_pct=None, ask=ask)
    if S.live("followc") and not storage.trade_exists("followc", asset, start, dry_run=False) and S.live_blocked(now) is None:
        S._spawn(_live(base, token, cap, ready_sum(asset, start, cap, usdc), note, wallet.opposite(token, now, "followc")))
    price, spent = S.dry_fill(token, cap, usdc)
    if price is None or spent < S.MIN_TRADE_USDC:
        return None
    fee = S.fee_for(asset, tf, spent, price)
    return storage.trade_log(**base, price=price, size_usdc=spent, shares=round(spent / price, 4), fee_usdc=fee,
                             dry_run=1, status="DRY", note=note[:300])


async def _live(base: dict, token: str, cap: float, usdc: float, note: str, opp: str | None) -> None:
    """Реальная покупка ⛓: FAK по ≤ потолка (готовым ордером — его подписывает prepare на подходе к участку, иначе обычной
    отправкой), до 2 попыток; купилось — 🛡 проверка переворота."""
    t0 = time.monotonic()
    got, last, paths = await wallet.send_buy(token, cap, usdc, base["asset"], p="followc")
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
    flip = await wallet.flip_check("followc", base, tid, token, opp, spent, shares)
    S._spawn(S.refresh_bank(force=True))
    await S.notify(f"✅ ⛓ След-блокчейн {base['asset'].upper()} {base['tf']}: {base['side']} ${spent:.2f} по "
                   f"{price:.3f} за {base['t_left']:.0f} с до конца ({lat:.0f} мс)")
    if flip:
        await S.notify(flip)


# ------------------------------------------ 🔎 проверка и 🧾 сверка ----

def past_info(token: str, ts: float) -> tuple | None:
    """(монета, tf, старт, конец, сторона) прошлого события: текущее окно ⛓ или его сделка с этим токеном из истории."""
    info = wallet.token_info(token, ts, "followc")
    if info is not None:
        return info[:5]
    h = storage.fhis_by_token(token)
    dur = {"5m": 300, "15m": 900, "4h": 14400}.get(str((h or {}).get("tf") or ""), 0)
    if h and h.get("start_ts") and dur:
        return h["asset"], h["tf"], int(h["start_ts"]), int(h["start_ts"]) + dur, h["side"]
    return None


def past_row(d: dict, ts: float | None, action: str, now: float, src: str = SRC_CHECK) -> int | None:
    """Строка follow_chain для прошлого события (🔎 проверка, 🧾 сверка) — ставок по таким нет."""
    t = ts if ts is not None else now
    row = dict(ts=t, block_ts=ts, block=d["block"], tx=d["tx"], log_index=d["log_index"], exchange=d["exchange"],
               role=d["role"], order_side=d["order_side"], token_id=d["token"], price=round(d["price"], 4),
               size=round(d["size"], 4), action=action, src=src)
    pi = past_info(d["token"], t)
    if pi:
        asset, tf, start, end, side = pi
        row.update(asset=asset, tf=tf, start_ts=start, side=side, t_left=round(end - t, 2))
    return storage.fchain_log(**row)


def check_minutes(now: float) -> int:
    """Первое подключение — CHAIN_CHECK_MIN мин; переподключение — только «дыра» без связи (+1 мин, не меньше 2)."""
    full = max(0, int(settings.CHAIN_CHECK_MIN))
    if not state["down_ts"]:
        return full
    return min(full, max(2, int((now - state["down_ts"]) // 60) + 2))


async def check_recent(now: float | None = None, mins: int | None = None) -> dict:
    """🔎 При подключении: его события за CHAIN_CHECK_MIN мин тем же фильтром, что у подписки (eth_getLogs). Без ставок —
    видно, что ⛓ его сделки находит; что было до подключения — строки «🔎 до подключения»."""
    now = time.time() if now is None else now
    mins = max(0, int(settings.CHAIN_CHECK_MIN) if mins is None else int(mins))
    res = {"ts": now, "min": mins, "found": 0, "last_ts": None, "error": ""}
    if not mins:
        return res
    span = min(CHECK_MAX_BLOCKS, mins * 60)                     # блок Polygon ~1.1 с: с запасом, лишнее — по времени
    logs = None
    for attempt in range(CHECK_TRIES):
        try:
            head = _int(await rpc("eth_blockNumber", []))
            # до «latest», а не до head: на 15.12 сервер узла, отвечавший на eth_getLogs, ещё не знал блок head
            # с другого сервера — «invalid block range params»
            logs = await rpc("eth_getLogs", [log_filter(fromBlock=hex(max(0, head - span)), toBlock="latest")])
            res["error"] = ""
            break
        except Exception as exc:  # noqa: BLE001
            res["error"] = f"{exc}"[:150]
            log.info("⛓ проверка при подключении (попытка %s): %s", attempt + 1, exc)
            if attempt + 1 < CHECK_TRIES:
                await asyncio.sleep(CHECK_RETRY_SEC)
    if logs is None:
        state["check"] = res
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
    """Сколько его сделок из истории: поймано живьём (подписка / ⚡ опрос) / догнала проверка при подключении /
    пропущено / ещё не ясно."""
    out = {"his": len(txs), "caught": 0, "by_poll": 0, "filled": 0, "missed": 0, "open": 0}
    for t in txs:
        rows = seen.get(t, [])
        acts = [a for a, _src in rows]
        live = [src for a, src in rows if not a.startswith(PAST_MARKS)]
        if live:
            out["caught"] += 1
            out["by_poll"] += SRC_SUB not in live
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
            past_row(d, ts if ts is not None else when[tx], f"{MISS_MARK}: {why}", now, SRC_AUDIT)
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
        if every <= 0 or not active() or not state["run_since"]:
            continue
        try:
            await audit()
        except Exception as exc:  # noqa: BLE001
            state["audit"] = {**(state.get("audit") or {}), "ts": time.time(), "error": f"{exc}"[:150]}
            log.info("⛓ сверка: %s", exc)


# ------------------------------------------------- ⚡ опрос (страховка) ----

def zone() -> tuple[float, float]:
    """Зона ставок ⛓ в секундах до конца 5-минутного окна: [followc_to−1, followc_from+10]."""
    return float(_rs("followc_to")) - 1.0, float(_rs("followc_from")) + 10.0


def in_zone(now: float) -> bool:
    lo, hi = zone()
    return lo <= 300 - (now % 300) <= hi


def zone_wait(now: float) -> float:
    """Сколько секунд до начала следующей зоны (0 — уже в зоне)."""
    lo, hi = zone()
    t_left = 300 - (now % 300)
    if t_left > hi:
        return t_left - hi
    return t_left + 300 - hi if t_left < lo else 0.0


def _live_sums(now: float) -> dict[str, tuple[float, float]]:
    """{стратегия: (потолок, USDC)} реальных ⛓ и ⛓ Разгона на ближайшее окно."""
    from src import roll
    out = {}
    if S.on("followc") and S.live("followc") and S.live_blocked(now) is None:
        cap = round(S.price_range("followc")[1], 2)
        out["followc"] = (cap, S.order_usdc("followc", cap))
    if S.on("roll") and S.live("roll") and not roll.blocked():
        st = roll.state(False)
        usdc = roll.order_usdc(st, False) if st and not st["open"] else 0.0
        if usdc > 0:
            out["roll"] = (roll.cap(), usdc)
    return out


def ready_sum(asset: str, start: int, cap: float, usdc: float) -> float:
    """Сумма реальной ⛓: если на это окно уже подписаны ордера почти на столько же (±READY_TOL) — их сумма. Ставка в % банка
    меняется от каждой ставки других стратегий, а готовый ордер подходит только на ту сумму, на которую подписан."""
    c, v = ((_prep.get((asset, start)) or {}).get("sums") or {}).get("followc") or (None, 0.0)
    return v if c == cap and abs(v - usdc) <= READY_TOL * usdc + 1e-9 else usdc


def prepare(now: float) -> int:
    """v3.3.16: на подходе к участку ⛓ (за 10 с до него) подписать ордера реальных ⛓ и ⛓ Разгона по обоим токенам окна — в
    момент его покупки готовый только отправляется — и держать соединение с биржей тёплым (раз в PREP_EVERY_SEC). Сумма
    успела смениться (у Разгона пришёл итог прошлой ставки) — подписать и новую. → сколько сумм отдали на подпись."""
    from src import presign
    n = 0
    for asset in S.coins("followc"):
        w = windows.current(asset, now)
        if w is None:
            continue
        got = _prep.get((asset, w.start))
        if got and now - got["ts"] < PREP_EVERY_SEC:
            continue
        if got is None:
            if len(_prep) > 500:
                _prep.clear()
            got = _prep[(asset, w.start)] = {"ts": now, "signed": set(), "sums": {}}
        got["ts"] = now
        sums = _live_sums(now)
        if not sums:
            continue
        S._spawn(S._warm(w.up))
        if not (settings.FOLLOW_PRESIGN and presign.status["enabled"]):
            continue
        for p, item in sums.items():
            if p == "followc":
                item = (item[0], ready_sum(asset, w.start, *item))        # сдвинулась чуть-чуть — новые не подписываем
            got["sums"][p] = item
            if item not in got["signed"]:
                got["signed"].add(item)
                n += 1
                S._spawn(S._presign_job([w.up, w.down], item[0], item[1], PREP_ORDERS, w.end))
    return n


async def poll_once(now: float | None = None) -> int:
    """Новые блоки тем же фильтром, что у подписки: один HTTP-запрос пакетом — номер блока + eth_getLogs «с прошлого
    раза до последнего» (latest). Его события, которых ещё не было, — в работу."""
    now = time.time() if now is None else now
    last = _poll["last"]
    if last is None:                                       # вход в зону: от свежего номера блока (newHeads / пульс)
        est = state["block"] if state["block"] and now - state["block_ts"] < 20 else None
        frm = (est if est is not None else _int(await rpc("eth_blockNumber", []))) - POLL_BACK
    else:
        frm = last - POLL_OVERLAP + 1
    _poll["n"] += 1
    _poll["ts"] = now
    head_hex, logs = await rpc_batch([("eth_blockNumber", []),
                                      ("eth_getLogs", [log_filter(fromBlock=hex(max(0, frm)), toBlock="latest")])])
    _poll["last"] = _int(head_hex)
    _poll["error"] = ""
    found = 0
    for lg in logs or []:
        if await safe_on_log(lg, time.time(), SRC_POLL) is not None:
            found += 1
    _poll["found"] += found
    return found


async def poll_loop() -> None:
    """В зоне ставок — опрос раз в CHAIN_POLL_SEC; вне зоны — ждём (запросов нет)."""
    while True:
        every = float(settings.CHAIN_POLL_SEC)
        now = time.time()
        if every <= 0 or not active() or not (settings.POLYGON_WS_URL or settings.POLYGON_RPC_URL):
            _poll["last"] = None
            await asyncio.sleep(5)
            continue
        if not in_zone(now):
            _poll["last"] = None
            await asyncio.sleep(min(5.0, max(0.2, zone_wait(now))))
            continue
        try:
            prepare(now)
        except Exception as exc:  # noqa: BLE001
            log.debug("⛓ подготовка: %s", exc)
        try:
            await poll_once(now)
        except Exception as exc:  # noqa: BLE001
            _poll["errors"] += 1
            _poll["error"] = _poll["last_error"] = f"{exc}"[:150]
            log.debug("⛓ опрос: %s", exc)
        await asyncio.sleep(max(0.2, every - (time.time() - now)))


async def _watch_sub(k: tuple, block_ts: float | None = None) -> None:
    """Опрос нашёл его событие первым: подписка не принесла его за CHAIN_SUB_GRACE_SEC с — значит, заглохла. Не винить
    подписку за события из блоков до неё (пока шло переподключение, их приносит только опрос) — иначе переподписка
    плодила бы новые «дыры» и новые переподписки."""
    sub_ts = state["sub_ts"]
    await asyncio.sleep(max(1, int(settings.CHAIN_SUB_GRACE_SEC)))
    if k in _sub_got or not state["connected"] or not state["sub"]:
        return
    if block_ts is None or not sub_ts or block_ts < sub_ts + 2 or state["sub_ts"] != sub_ts:
        return                                             # событие старше подписки или она уже новая
    state["sub_missed"] += 1
    await resubscribe(f"подписка не принесла его сделку за {settings.CHAIN_SUB_GRACE_SEC} с (нашёл ⚡ опрос)")


async def safe_on_log(lg: dict, now: float, src: str) -> int | None:
    """on_log, но сбой на одном событии не рвёт соединение и не останавливает опрос — считается и пишется в лог."""
    try:
        return await on_log(lg, now, src)
    except Exception as exc:  # noqa: BLE001
        state["errors"] += 1
        state["last_err"] = f"{type(exc).__name__}: {exc}"[:200]
        log.exception("⛓ событие (%s): %s", src, exc)
        return None


# -------------------------------------------------------------- связь ----

async def _heartbeat(ws) -> None:
    """Раз в CHAIN_HEARTBEAT_SEC — номер блока (видно, что связь жива); долго тишина или новые блоки по подписке не
    идут — закрыть, цикл переподключится и подпишется заново."""
    i = HB_ID0
    while True:
        await ws.send(json.dumps({"jsonrpc": "2.0", "id": i, "method": "eth_blockNumber", "params": []}))
        i += 1
        await asyncio.sleep(max(1, settings.CHAIN_HEARTBEAT_SEC))
        now = time.time()
        if now - state["last_msg"] > settings.CHAIN_STALE_SEC:
            state["error"] = f"узел молчит дольше {settings.CHAIN_STALE_SEC} с — переподключаюсь"
            await ws.close()
            return
        stale = int(settings.CHAIN_HEAD_STALE_SEC)
        if stale > 0 and state["heads_sub"] and now - state["head_ts"] > stale:
            state["head_stale"] += 1
            state["error"] = f"новые блоки по подписке не идут {stale} с — подписка заглохла, переподключаюсь"
            await ws.close()
            return
        every = int(settings.CHAIN_RESUB_SEC)
        if every > 0 and state["sub"] and now - state["sub_ts"] > every:
            await refresh_sub(ws)


async def refresh_sub(ws) -> None:
    """Новая подписка на том же соединении, затем снять старую: узел обрабатывает по порядку — разрыва нет."""
    old = state["sub"]
    state["sub_ts"] = time.time()
    state["refreshes"] += 1
    await ws.send(json.dumps(sub_request()))
    if old:
        await ws.send(json.dumps({"jsonrpc": "2.0", "id": UNSUB_ID, "method": "eth_unsubscribe", "params": [old]}))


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
        p = msg.get("params") or {}
        res = p.get("result")
        if state["heads_sub"] and p.get("subscription") == state["heads_sub"]:
            _on_head(res, now)
        elif isinstance(res, dict):
            await safe_on_log(res, now, SRC_SUB)
        return
    mid = msg.get("id")
    if mid == SUB_ID:
        if msg.get("error"):
            raise RuntimeError(f"узел не принял подписку: {msg['error']}")
        state["sub"], state["sub_ts"] = msg.get("result"), now
        return
    if mid == UNSUB_ID:
        return
    if mid == HEADS_ID:
        if msg.get("error"):
            state["heads_sub"], state["heads_err"] = None, f"{msg['error']}"[:150]
        else:
            state["heads_sub"], state["heads_err"], state["head_ts"] = msg.get("result"), "", now
        return
    if isinstance(mid, int) and mid >= HB_ID0 and msg.get("result"):
        try:
            state["block"] = _int(msg["result"])
            state["block_ts"] = now
        except (TypeError, ValueError):
            pass


def _on_head(res, now: float) -> None:
    """Новый блок по подписке newHeads: подписки на этом соединении живы."""
    state["head_ts"] = now
    try:
        state["block"] = _int((res or {}).get("number"))
        state["block_ts"] = now
    except (TypeError, ValueError, AttributeError):
        pass


async def run_forever() -> None:
    book_stream.add_trade_listener(on_ws_trade)
    await asyncio.gather(_ws_loop(), audit_loop(), poll_loop())


async def _ws_loop() -> None:
    backoff = 1.0
    while True:
        url = settings.POLYGON_WS_URL
        if not active() or not url:
            state["connected"] = False
            await asyncio.sleep(5)
            continue
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=20, max_size=2 ** 22,
                                          open_timeout=15) as ws:
                state.update(connected=True, since=time.time(), last_msg=time.time(), error="", sub=None,
                             heads_sub=None, heads_err="", head_ts=time.time())
                state["run_since"] = state["run_since"] or state["since"]
                _conn["ws"] = ws
                await ws.send(json.dumps(sub_request()))
                if int(settings.CHAIN_HEAD_STALE_SEC) > 0:
                    await ws.send(json.dumps(heads_request()))
                backoff = 1.0
                hb = asyncio.create_task(_heartbeat(ws))
                S._spawn(check_recent(mins=check_minutes(time.time())))
                try:
                    async for raw in ws:
                        await handle_message(raw)
                        if not active():
                            break
                finally:
                    hb.cancel()
                    _conn["ws"] = None
                    state["down_ts"] = time.time()
                    state["last_drop"] = state["error"]
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            state["error"] = f"{exc}"[:200]
            state["last_drop"] = f"{type(exc).__name__}: {exc}"[:200] if f"{exc}" else type(exc).__name__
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
    if not active():
        return f"⛓ Узел Polygon: {url} — ⛓ выключена, не подключаюсь"
    if state["connected"]:
        blk = (f", блок {state['block']} ({now - state['block_ts']:.0f} с назад)" if state["block"] else "")
        sub = "" if state["sub"] else ", подписка ждёт ответа узла"
        quiet = now - state["head_ts"]
        heads = (f", ⚠️ новые блоки по подписке не идут {quiet:.0f} с" if state["heads_sub"] and quiet > 10 else "")
        return f"⛓ Узел Polygon: {url} — ✅ на связи{blk}{sub}{heads}"
    err = f": {state['error']}" if state["error"] else ""
    return f"⛓ Узел Polygon: {url} — ❌ нет связи{err} (переподключений {state['reconnects']})"


def poll_line() -> str:
    every = float(settings.CHAIN_POLL_SEC)
    if every <= 0:
        return "⚡ Опрос узла выключен (CHAIN_POLL_SEC=0) — только подписка"
    lo, hi = zone()
    out = f"⚡ Опрос узла (страховка подписки): раз в {every:g} с за {hi:.0f}–{max(0.0, lo):.0f} с до конца окна"
    if _poll["n"]:
        out += f"; опросов {_poll['n']}, первым нашёл его событий: {state['first_poll']}"
    if _poll["errors"]:
        out += f"; ошибок {_poll['errors']}" + (f" (последняя: {_poll['last_error']})" if _poll["last_error"] else "")
    return out


def guard_line() -> str | None:
    """🩺 Что делали страховки: переподписки, переподключения, сбои разбора."""
    parts = []
    if state["reconnects"] and state["connected"]:
        why = state["last_drop"] or "узел закрыл соединение"
        ago = f" {_ago(state['down_ts'], time.time())}" if state["down_ts"] else ""
        parts.append(f"переподключений {state['reconnects']} (последнее{ago}: {why})")
    if state["sub_missed"]:
        parts.append(f"подписка молчала, а опрос нашёл — переподписок {state['sub_missed']}")
    if state["head_stale"]:
        parts.append(f"новые блоки не шли — переподключений {state['head_stale']}")
    if state["refreshes"]:
        parts.append(f"плановых обновлений подписки {state['refreshes']}")
    if state["heads_err"]:
        parts.append(f"узел не дал подписку на новые блоки: {state['heads_err']}")
    if state["errors"]:
        parts.append(f"❗ ошибок разбора событий {state['errors']} (последняя: {state['last_err']})")
    return "🩺 " + "; ".join(parts) if parts else None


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
        err = wallet.api.get("error") or ""
        return f"{head}: " + (f"история сделок не грузится — {err}" if err else
                              "его сделок в истории с подключения пока нет")
    caught = f"поймано живьём {a['caught']}"
    if a.get("by_poll"):
        caught += f" (первым — ⚡ опрос: {a['by_poll']})"
    parts = [caught]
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


def why_group(action: str) -> str:
    """Причина «без ставки» без чисел — одной группой, какие бы настройки ни были в момент решения (15.12: «его цена
    0.990 вне 0.95–0.98» после смены цены на 0.99 выглядело как ошибка)."""
    a = str(action or "")
    for start, name in (("его цена", "его цена вне диапазона"), ("вне участка", "вне участка по времени"),
                        ("нет продавца", "нет продавца по нашей цене"), ("рынок ушёл", "рынок ушёл ниже диапазона"),
                        (wallet.SKIP_MARK, "⏭ пропуск окна"), ("ставка:", "мало объёма")):
        if a.startswith(start):
            return name
    return a.split(" (")[0].split(":")[0]


def _past(r: dict) -> bool:
    return str(r.get("action") or "").startswith(PAST_MARKS)


def _med(xs) -> float:
    xs = sorted(xs)
    return xs[len(xs) // 2]


def lines(since_ts: float = 0, until_ts: float | None = None) -> list[str]:
    now = time.time()
    rows = storage.fchain_rows(since_ts, until_ts)
    out = [status_line(now)]
    if until_ts is None:                                   # экран ⛓ (в дневном итоге — только цифры)
        out.append(poll_line())
        out += [x for x in (guard_line(), contracts_line(), check_line(now), audit_line(now)) if x]
    live = [r for r in rows if not _past(r)]
    past = [r for r in rows if _past(r)]
    if not live:
        out.append("Его сделок живьём пока нет" + (" (с запуска)" if not since_ts else ""))
    else:
        buys = [r for r in live if r["order_side"] == "BUY" and r["asset"]]
        bets = [r for r in live if r["action"] == "ставка"]
        out.append(f"Его сделок из блокчейна живьём: {len(live)} (покупок в окнах ⛓: {len(buys)}), ставок ⛓: "
                   f"{len(bets)}")
        n_poll = sum(1 for r in live if r["src"] == SRC_POLL)
        if n_poll:
            out.append(f"Первым принёс: подписка — {len(live) - n_poll}, ⚡ опрос — {n_poll}")
        if until_ts is None:
            if state["poll_lead"]:
                out.append(f"Подписка приносила позже опроса на {_med(state['poll_lead']):.1f} с (медиана, раз: "
                           f"{len(state['poll_lead'])})")
            if state["sub_lead"]:
                out.append(f"Опрос находил позже подписки на {_med(state['sub_lead']):.1f} с (медиана, раз: "
                           f"{len(state['sub_lead'])})")
        late = [r["ts"] - r["block_ts"] for r in live if r["block_ts"]]
        if late:
            out.append(f"Приходят через {_med(late):.1f} с после блока (медиана, событий: {len(late)}; время блока — с "
                       f"точностью до секунды)")
        lags = sorted(r["ws_lag"] for r in live if r["ws_lag"] is not None)
        if lags:
            out.append(f"Позже потока биржи: медиана {lags[len(lags) // 2]:.1f} с, у 90% — до "
                       f"{lags[min(len(lags) - 1, int(len(lags) * 0.9))]:.1f} с (сделок: {len(lags)})")
        why: dict = {}
        for r in live:
            a = str(r["action"] or "")
            if a and a != "ставка" and r["order_side"] == "BUY" and r["asset"]:
                k = why_group(a)
                why[k] = why.get(k, 0) + 1
        if why:
            out.append("Без ставки: " + ", ".join(f"{k} — {v}" for k, v in sorted(why.items(), key=lambda kv: -kv[1])))
    if past:
        n_chk = sum(1 for r in past if str(r["action"]).startswith(CHECK_MARK))
        n_miss = len(past) - n_chk
        out.append(f"Не живьём (без ставок): нашла проверка при подключении — {n_chk}"
                   + (f", ❗ пропущено (нашла сверка) — {n_miss}" if n_miss else ""))
    return out
