"""
Высокочастотная запись концов окон BTC — чтобы по его сделкам (👣, подтверждённым историей) увидеть, что сдвинулось
первым: Binance, фьючерсы, Coinbase, Chainlink или стакан, и на сколько миллисекунд раньше.

В последние HF_SEC секунд каждого окна BTC 5m и 15m каждые HF_STEP_MS мс — строка:
  [мс до конца, bin, binf, cb, chainlink, мс с приёма chainlink, ask UP, bid UP, ask DOWN, bid DOWN,
   объём лучшего ask UP, объём лучшего ask DOWN]
и все сделки рынка по токенам окна (поток last_trade_price): [время биржи мс, наш приём мс, сторона окна UP/DOWN,
цена, размер, BUY/SELL]. Окно закончилось — путь и сделки ложатся в таблицу hf_windows (JSON); в 📤 Файлах — zip
за последние сутки.
"""
from __future__ import annotations
import asyncio
import io
import json
import logging
import time
import zipfile

from config import settings
from src import book_stream, chainlink_feed, fastfeed, storage, windows

log = logging.getLogger("hf")

HF_SEC = 75
HF_STEP_MS = 200


class _Rec:
    __slots__ = ("asset", "tf", "start", "end", "up", "down", "path", "trades")

    def __init__(self, asset, tf, start, end, up, down):
        self.asset, self.tf, self.start, self.end, self.up, self.down = asset, tf, start, end, up, down
        self.path: list = []
        self.trades: list = []


_recs: dict[tuple, _Rec] = {}
_by_token: dict[str, tuple] = {}


def reset() -> None:
    _recs.clear()
    _by_token.clear()


def _r(v, nd=2):
    return None if v is None else round(float(v), nd)


def _windows_now(now: float) -> list[tuple]:
    out = []
    w = windows.current("btc", now)
    if w is not None:
        out.append(("btc", "5m", w.start, w.end, w.up, w.down))
    from src import follow
    w15 = follow._w15.get("btc")
    if w15 is not None and w15.start <= now < w15.end:
        out.append(("btc", "15m", w15.start, w15.end, w15.up, w15.down))
    return out


def sample(now: float | None = None) -> None:
    now = time.time() if now is None else now
    for asset, tf, start, end, up, down in _windows_now(now):
        left = end - now
        if not 0 <= left <= HF_SEC:
            continue
        key = (asset, tf, start)
        rec = _recs.get(key)
        if rec is None:
            rec = _recs[key] = _Rec(asset, tf, start, end, up, down)
            _by_token[up] = key
            _by_token[down] = key
        cl, age = chainlink_feed.latest(asset, now)
        au, bu = book_stream.best_ask(up), book_stream.best_bid(up)
        ad, bd = book_stream.best_ask(down), book_stream.best_bid(down)
        bk_u, bk_d = book_stream.get_book(up) or {}, book_stream.get_book(down) or {}
        su = (bk_u.get("asks") or {}).get(au) if au is not None else None
        sd = (bk_d.get("asks") or {}).get(ad) if ad is not None else None
        rec.path.append([int(left * 1000), _r(fastfeed.mid("bin")), _r(fastfeed.mid("binf")), _r(fastfeed.mid("cb")),
                         _r(cl, 3), int(age * 1000) if age is not None else None, _r(au, 3), _r(bu, 3), _r(ad, 3),
                         _r(bd, 3), _r(su, 1), _r(sd, 1)])
    for key, rec in list(_recs.items()):
        if now >= rec.end + 2:
            _flush(rec)
            _recs.pop(key, None)
            _by_token.pop(rec.up, None)
            _by_token.pop(rec.down, None)


def on_trade(msg: dict, recv_ms: int | None = None) -> None:
    token = str(msg.get("asset_id") or "")
    key = _by_token.get(token)
    if key is None:
        return
    rec = _recs.get(key)
    if rec is None:
        return
    try:
        ex = int(float(msg.get("timestamp")))
    except (TypeError, ValueError):
        ex = None
    rec.trades.append([ex, recv_ms, "UP" if token == rec.up else "DOWN", _r(msg.get("price"), 4),
                       _r(msg.get("size"), 4), str(msg.get("side") or "")])


def _flush(rec: _Rec) -> None:
    if not rec.path:
        return
    try:
        storage.hf_save(asset=rec.asset, tf=rec.tf, start_ts=rec.start,
                        path=json.dumps(rec.path, separators=(",", ":")),
                        trades=json.dumps(rec.trades, separators=(",", ":")))
    except Exception as exc:  # noqa: BLE001
        log.warning("hf: %s", exc)


async def run_forever() -> None:
    book_stream.add_trade_listener(on_trade)
    step = HF_STEP_MS / 1000.0
    while True:
        try:
            sample()
        except Exception as exc:  # noqa: BLE001
            log.debug("hf sample: %s", exc)
        await asyncio.sleep(step - (time.time() % step))


def export_zip(since_ts: float) -> tuple[bytes, int] | None:
    rows = storage.hf_rows(since_ts)
    if not rows:
        return None
    import csv
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        out = io.StringIO()
        w = csv.writer(out)
        w.writerow(["asset", "tf", "start_ts", "path", "trades"])
        for r in rows:
            w.writerow([r["asset"], r["tf"], r["start_ts"], r["path"], r["trades"]])
        zf.writestr("hf_windows.csv", out.getvalue())
    return buf.getvalue(), len(rows)
