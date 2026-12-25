"""
Кошелёк hanbaoji888 (FOLLOW_WALLET) — общее для ⛓ След-блокчейн (src/chain_follow.py) и ⛓ Разгона (src/roll.py): окно и сторона
по токену его сделки, отправка реального ордера, 🛡 переворот и история его сделок.

История (data-api.polymarket.com/v2/trades?user=…) приходит через ~3 мин, для входа она не годится — по ней 🧾 сверка раз в
CHAIN_AUDIT_SEC проверяет, не пропустила ли подписка на блокчейн его сделку и не сменился ли контракт биржи (follow_his).

👣 След (угадывал его сделки по размеру в потоке биржи) убран в v3.3.16: 370 сигналов из 453 были чужими, а ⛓ видит его сделки
точно. Рынки — только 5m.
"""
from __future__ import annotations
import asyncio
import logging
import time

import httpx

from config import settings
from src import runtime_state, storage, windows
from src import strategies as S

log = logging.getLogger("wallet")

DATA_API = "https://data-api.polymarket.com"
TRADES_PATH = "/v2/trades"     # старый /trades с 10.12.2026 отвечает 410 Gone
HIS_KEEP = 3000
HIS_LIMIT = 100

_seen_his: set = set()
_http: dict = {"client": None}
api: dict = {"last_ok": 0.0, "error": "", "polls": 0, "started": time.time()}


def reset() -> None:
    _seen_his.clear()
    _http["client"] = None
    api.update(last_ok=0.0, error="", polls=0, started=time.time())


def _rs(key: str):
    return runtime_state.get(key)


# --------------------------------------------------------------- окно ----

def _window_of(token: str, now: float, p: str = "followc"):
    """Текущее окно 5m монет стратегии p, где есть этот токен, или None."""
    for asset in S.coins(p):
        w = windows.current(asset, now)
        if w is not None and token in (w.up, w.down):
            return w
    return None


def token_info(token: str, now: float, p: str = "followc") -> tuple | None:
    """(монета, tf, старт, конец, сторона, слаг) для токена текущего окна 5m монет стратегии p; чужой — None."""
    w = _window_of(token, now, p)
    if w is None:
        return None
    return w.asset, "5m", w.start, w.end, "UP" if token == w.up else "DOWN", w.slug


def opposite(token: str, now: float, p: str = "followc") -> str | None:
    """Токен другой стороны того же окна (для 🛡 переворота)."""
    w = _window_of(token, now, p)
    if w is None:
        return None
    return w.down if token == w.up else w.up


# ------------------------------------------------------------ ⏭ пропуск ----

SKIP_MARK = "⏭"


def skip_zone(t_left: float) -> bool:
    """⏭ Первая его покупка окна за follow_skip_to…follow_skip_from с до конца — окно пропускаем (0 и 0 — выключено)."""
    hi, lo = float(_rs("follow_skip_from") or 0), float(_rs("follow_skip_to") or 0)
    return hi > lo and lo - 1e-9 <= t_left < hi - 1e-9


def skip_text() -> str:
    hi, lo = int(_rs("follow_skip_from") or 0), int(_rs("follow_skip_to") or 0)
    return f"участок {lo}–{hi} с" if hi > lo else "выключен"


# ------------------------------------------------------- реальный ордер ----

async def send_buy(token: str, cap: float, usdc: float, asset: str, tries: int = 2, p: str = "followc"):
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
                # выключаем. Повтор — сразу и обычной отправкой, попытка не считается.
                if "allowance" not in text and not any(m in text for m in S._MONEY_MARKERS):
                    presign.disable(f"ошибка отправки готового ордера: {exc}")
                force_normal = True
                continue
            else:
                last = f"ошибка: {exc}"[:200]
                if polymarket_client.is_fatal_error(exc) or any(m in text for m in S._MONEY_MARKERS):
                    await S._notify_error(p, asset, exc)
                    break
        i += 1
        if i < tries:
            await asyncio.sleep(0.2)
    return got, last, paths


async def flip_check(p: str, base: dict, tid, token: str, opp: str | None, spent: float, shares: float) -> str | None:
    """🛡 Переворот (src/flip_guard.py) для ⛓ и ⛓ Разгона: купилось намного дешевле ask сигнала — сразу другая сторона."""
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


async def fetch_his(limit: int = HIS_LIMIT) -> list[dict]:
    """Его последние сделки: GET data-api /v2/trades?user=…&limit=… → {"data": [...], "pagination": {...}}. Соединение одно
    на все запросы (v3.3.16; раньше каждый раз открывали новое)."""
    client = _http["client"]
    if client is None:
        client = _http["client"] = httpx.AsyncClient(timeout=10, headers={"User-Agent": "Mozilla/5.0"})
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
    """Его сделки из истории → follow_his (для 🧾 сверки). Возвращает, сколько новых."""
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
        new += rid is not None
    return new


async def poll_his() -> bool:
    """Один опрос истории его сделок — если включена ⛓ или ⛓ Разгон."""
    from src import chain_follow
    if not chain_follow.active():
        return False
    try:
        trades = await fetch_his()
        api.update(last_ok=time.time(), error="", polls=api["polls"] + 1)
        ingest_his(trades, time.time())
        return True
    except Exception as exc:  # noqa: BLE001
        api["error"] = (f"{exc}" or type(exc).__name__)[:150]
        _http["client"] = None                               # соединение могло сломаться — в следующий раз новое
        log.debug("история его сделок: %s", exc)
        return False


async def run_forever() -> None:
    """История его сделок — раз в FOLLOW_POLL_SEC."""
    while True:
        await poll_his()
        await asyncio.sleep(max(5, int(settings.FOLLOW_POLL_SEC)))
