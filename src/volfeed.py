"""
Обычный размах цены BTC и ETH — для 🧮 Запаса, 🪂 Просадки и 🏃 Погони-4 (v3.3.15) и для фильтра запаса ⚡ Импульса (v3.3.16).

Зачем. Отрыв от страйка в процентах сам по себе ничего не значит: 0.05% в тихом рынке — почти решённое окно, в бурном —
монетка. Кошелёк, за которым ходит ⛓, меряет отрыв в «сигмах» — против волатильности за последние 15 минут и час (разбор
24.12: по ней его входы угадываются на 0.90 из 1, по объёму заявок — на 0.6, почти наугад). Здесь — то же самое.

σ — насколько цена обычно уходит за √секунду, в %: по секундным ценам Binance за последние 1 мин, 5 мин и 1 ч, сложенным с
весами WEIGHTS. Веса и «пол» подобраны на 20.10–27.11, дальше не менялись; всё, что проверялось (28.11–24.12), — уже после.

Откуда цены. Живые — те же секундные свечи Binance, что слушает exch_feed (он передаёт их сюда). Прошлый час при запуске и
дыры после обрыва — запросом к Binance (REST), 4 запроса по 1000 секунд на монету.
"""
from __future__ import annotations
import asyncio
import logging
import math
import time

from config import settings

log = logging.getLogger("volfeed")

SPANS = (60, 300, 3600)                      # окна, секунд
WEIGHTS = {                                  # монета -> (веса σ² по SPANS), пол — % (точность самой цены)
    "btc": ((0.16948, 0.61130, 0.51112), 0.00352),
    "eth": ((0.22646, 0.54003, 0.36333), 0.00491),
}
LONG = SPANS[-1]
KEEP_SEC = LONG + 400
MIN_COVER = 0.9                              # меньше 90% секунд часа — σ не считаем
MIN_LAST_MIN = 45                            # и секунд за последнюю минуту
MAX_LAG_SEC = 10                             # последняя секунда старше — поток встал
CLIP = 0.02                                  # скачок больше 2% за секунду — сбой данных
FILL_EVERY_SEC = 20.0
CHUNK = 1000                                 # свечей в одном запросе

_px: dict[str, dict[int, float]] = {}        # монета -> {секунда: цена на её конец}
_cache: dict[str, tuple] = {}                # монета -> (последняя секунда, сколько секунд в словаре, σ, секунд за час)
_fill = {"ts": {}, "error": ""}


def reset() -> None:
    _px.clear()
    _cache.clear()
    _fill.update(ts={}, error="")


def put(asset: str, t: int, price: float) -> None:
    """Цена монеты на целую секунду t (закрытие секундной свечи Binance)."""
    if asset not in WEIGHTS or not price or price <= 0:
        return
    d = _px.setdefault(asset, {})
    d[int(t)] = float(price)
    if len(d) > KEEP_SEC + 300:
        for k in sorted(d)[:len(d) - KEEP_SEC]:
            d.pop(k, None)


def load(asset: str, klines) -> int:
    """Секундные свечи REST ([[мс открытия, o, h, l, close, …], …]): живые секунды не трогаем. → сколько добавили."""
    if asset not in WEIGHTS:
        return 0
    d = _px.setdefault(asset, {})
    n, edge = 0, time.time() - 1
    for k in klines or ():
        try:
            t, c = int(k[0]) // 1000 + 1, float(k[4])
        except (IndexError, TypeError, ValueError):
            continue
        if c > 0 and t <= edge and t not in d:           # последняя свеча может быть ещё не закрыта
            d[t] = c
            n += 1
    if n:
        _px[asset] = dict(sorted(d.items())[-KEEP_SEC:])
        _cache.pop(asset, None)
    return n


def _last(asset: str, now: float) -> int | None:
    """Последняя известная секунда не позже now."""
    d = _px.get(asset)
    if not d:
        return None
    t = int(now)
    for k in range(t, t - MAX_LAG_SEC - 1, -1):
        if k in d:
            return k
    return None


def minutes(asset: str, now: float | None = None) -> int:
    """Сколько минут последнего часа уже есть (для экрана)."""
    now = time.time() if now is None else now
    got = _cache.get(asset)
    if got and now - got[0] <= 2:                          # только что считали σ — тот же ответ без перебора
        return got[3] // 60
    d = _px.get(asset) or {}
    return sum(1 for t in d if now - LONG <= t <= now) // 60


def spans(asset: str, now: float) -> tuple | None:
    """(σ за 1 мин, 5 мин, 1 ч) в % на √секунду или None — часа цен ещё нет."""
    last = _last(asset, now)
    if last is None:
        return None
    d = _px[asset]
    got = _cache.get(asset)
    if got and got[0] == last and got[1] == len(d):
        return got[2]
    acc = [0.0] * len(SPANS)
    have = near = 0
    prev = None
    for t in range(last - LONG, last + 1):
        p = d.get(t)
        if p is None:
            continue
        have += 1
        near += t > last - 60
        if prev is not None:
            r = min(CLIP, max(-CLIP, math.log(p / prev)))
            r *= r
            for i, w in enumerate(SPANS):
                if t > last - w:
                    acc[i] += r
        prev = p
    out = None
    if have >= MIN_COVER * LONG and near >= MIN_LAST_MIN:
        out = tuple(math.sqrt(a / w) * 100 for a, w in zip(acc, SPANS))
    _cache[asset] = (last, len(d), out, have)
    return out


def sigma(asset: str, now: float) -> float | None:
    """σ на √секунду, % — смесь трёх окон."""
    s = spans(asset, now)
    if s is None:
        return None
    w = WEIGHTS[asset][0]
    return math.sqrt(sum(wi * si * si for wi, si in zip(w, s)))


def left_root(end_in: float) -> float:
    """√ разброса итоговой средней: end_in — секунд до момента, когда Polymarket закончит считать среднюю последней минуты.
    До её начала — весь путь цены плюс треть минуты, внутри — только недобранная часть."""
    rem = min(60.0, max(0.0, end_in))
    before = max(0.0, end_in - 60.0)
    return math.sqrt((rem / 60.0) ** 2 * before + rem ** 3 / 10800.0)


def margin(asset: str, gap_pct: float, end_in: float, now: float) -> float | None:
    """Запас: прогноз отрыва итога от страйка (в %, со знаком) ÷ обычный ход цены на оставшееся время. None — σ нет."""
    s = sigma(asset, now)
    if s is None:
        return None
    return gap_pct / (s * left_root(end_in) + WEIGHTS[asset][1])


# ------------------------------------------------------------ догрузка ----

def holes(asset: str, now: float) -> list[tuple[int, int]]:
    """Куски по CHUNK секунд последнего часа, где не хватает хотя бы 5 секунд: [(с, по)]."""
    d = _px.get(asset) or {}
    end = int(now) - 3                                 # самые свежие секунды ещё в пути
    out = []
    for hi in range(end, end - LONG - 60, -CHUNK):
        lo = max(hi - CHUNK, end - LONG - 60)
        if sum(1 for t in range(lo + 1, hi + 1) if t not in d) >= 5:
            out.append((lo, hi))
    return out


async def _get(client, asset: str, lo: int, hi: int):
    from src import exch_feed
    last = None
    for base in (settings.BINANCE_BASE_URL.rstrip("/"),) + exch_feed.BINANCE_REST:
        try:
            r = await client.get(f"{base}/api/v3/klines", params={
                "symbol": f"{asset.upper()}USDT", "interval": "1s", "limit": CHUNK,
                "startTime": lo * 1000, "endTime": hi * 1000 - 1})
            r.raise_for_status()
            return r.json()
        except Exception as exc:  # noqa: BLE001 — следующий адрес
            last = exc
    raise last or RuntimeError("нет адресов")


async def fill(client, now: float | None = None) -> int:
    """Догрузить недостающие куски последнего часа. → сколько секунд добавили."""
    now = time.time() if now is None else now
    n = 0
    for asset in WEIGHTS:
        if asset not in [a.lower() for a in settings.ASSETS]:
            continue
        for lo, hi in holes(asset, now):
            key = (asset, hi // CHUNK)
            if now - _fill["ts"].get(key, 0.0) < FILL_EVERY_SEC:
                continue
            _fill["ts"][key] = now
            try:
                n += load(asset, await _get(client, asset, lo, hi))
                _fill["error"] = ""
            except Exception as exc:  # noqa: BLE001 — без догрузки просто дождёмся живых цен
                _fill["error"] = f"{type(exc).__name__}: {exc}"[:150]
                log.debug("час цен %s: %s", asset, exc)
    if len(_fill["ts"]) > 200:
        _fill["ts"].clear()
    return n


async def run_forever() -> None:
    import httpx
    async with httpx.AsyncClient(timeout=10) as client:
        while True:
            try:
                await fill(client)
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001
                log.debug("volfeed: %s", exc)
            await asyncio.sleep(10)


def line(now: float | None = None) -> str:
    """«Обычный ход цены: BTC ~0.055% за минуту, ETH …» — для экранов."""
    now = time.time() if now is None else now
    out = []
    for a in WEIGHTS:
        s = sigma(a, now)
        out.append(f"{a.upper()} " + (f"~{s * math.sqrt(60):.3f}% за минуту" if s is not None
                                      else f"нет (собрано {minutes(a, now)} из 60 мин)"))
    return "Обычный ход цены: " + ", ".join(out) + (f"; догрузка: {_fill['error']}" if _fill["error"] else "")
