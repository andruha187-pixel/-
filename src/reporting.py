"""
Файлы в Telegram.
  📤 Файлы (кнопка) — всё, что в базе:
    *_trades.csv     — ставки всех стратегий (тестовые и реальные; стратегия — колонка strategy);
    *_windows.zip    — окна 5m по дням: страйк, путь [секунд до конца, ask UP, ask DOWN, цена Chainlink, ATR, bid UP,
                       bid DOWN, объёмы], стакан до открытия pre [секунд до открытия, ask UP, ask DOWN, bid UP, bid DOWN,
                       объём ask UP, объём ask DOWN] и исходы; части до ~40 МБ;
    *_windows4h.csv  — окна 4h: страйк, путь за последние 45 мин [секунд до конца, ask UP, ask DOWN, цена, bid UP,
                       bid DOWN], исход;
    *_follow_signals.csv / *_follow_his.csv — 👣: сигналы его почерка из потока (он/не он, ставка) и его сделки из
                       публичной истории (задержка истории, поймал ли бот);
    *_follow_chain.csv — ⛓: его сделки из блокчейна Polygon (насколько позже потока биржи пришли — ws_lag, что сделал
                       бот: ставка или почему нет);
    *_hf_btc.zip     — последние 75 с окон BTC 5m/15m за сутки, каждые 0.2 с: Binance спот/фьючерсы, Coinbase,
                       Chainlink, стакан + все сделки рынка с мс (разбор источника данных hanbaoji888);
    *_lock_attempts.csv — попытки 🔒 Замка, 🛡 Сейфа, ⚡ Импульса и всех 🏃 Погонь (колонка strategy; у 🏃-3 ask_path —
                       ask через 0.1–1 с после сигнала):
                       тест/реально, готовый ордер или обычный, задержка ответа биржи (мс), от сигнала (мс), исполнилось
                       ли и почём, ask лидера через 0.5 и 1 с после сигнала; у 🛡 — запас Z (z, z_fast). v3.3.10 —
                       разбор «не исполнился»: ответ биржи (error), 3 уровня стакана перед ордером (asks3), отставание
                       нашего стакана (feed_lag_ms), после отказа — наш стакан (ws_asks3_after), стакан биржи по REST
                       (rest_asks3, rest_ms) и сделки других рядом (trades_near).
  Раз в сутки (в REPORT_HOUR_UTC) — итог за прошедшие сутки по стратегиям и файл ставок за них.
"""
from __future__ import annotations
import asyncio
import csv
import io
import logging
import os
import time
import zipfile

from config import settings
from src import runtime_state, storage, strategies as S

log = logging.getLogger("reporting")

DAY = 86400
ZIP_PART_LIMIT = 40 * 1024 * 1024
CAPTION_LIMIT = 1000


def _csv_bytes(columns: list[str], rows: list) -> bytes:
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(columns)
    w.writerows(rows)
    return buf.getvalue().encode("utf-8")


def _write(path: str, data: bytes) -> str:
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "wb") as f:
        f.write(data)
    return path


def _stamp(ts: float) -> str:
    return time.strftime("%Y%m%d-%H%M", time.gmtime(ts))


def build_files(since_ts: int = 0, now: float | None = None) -> list[tuple[str, str]]:
    """[(путь, подпись)] — файлы за всё с since_ts."""
    now = time.time() if now is None else now
    base = os.path.join(settings.REPORTS_DIR, f"all_to_{_stamp(now)}")
    files = []
    trades = storage.trades_export(since_ts)
    if trades:
        files.append((_write(f"{base}_trades.csv", _csv_bytes(storage.TRADE_COLUMNS, trades)),
                      f"📊 Ставки всех стратегий: {len(trades)} строк"))
    first = storage.windows_first_ts()
    if first is not None:
        part, buf, zf, n = 1, None, None, 0
        start_day = max(int(since_ts), first) // DAY * DAY

        def open_part():
            b = io.BytesIO()
            return b, zipfile.ZipFile(b, "w", zipfile.ZIP_DEFLATED)

        buf, zf = open_part()
        for day in range(start_day, int(now) // DAY * DAY + DAY, DAY):
            rows = storage.windows_export(day, day + DAY)
            if not rows:
                continue
            zf.writestr(f"windows_{time.strftime('%Y%m%d', time.gmtime(day))}.csv",
                        _csv_bytes(storage.WINDOW_COLUMNS, rows))
            n += len(rows)
            if buf.tell() > ZIP_PART_LIMIT:
                zf.close()
                files.append((_write(f"{base}_windows_{part}.zip", buf.getvalue()), f"🔁 Окна 5m, часть {part}"))
                part += 1
                buf, zf = open_part()
        zf.close()
        if n and len(buf.getvalue()) > 200:
            name = f"{base}_windows.zip" if part == 1 else f"{base}_windows_{part}.zip"
            files.append((_write(name, buf.getvalue()), f"🔁 Окна 5m (путь и стакан до открытия): {n}"))
    w4 = storage.w4_export(since_ts)
    if w4:
        files.append((_write(f"{base}_windows4h.csv", _csv_bytes(storage.W4_COLUMNS, w4)), f"🕓 Окна 4h: {len(w4)}"))
    from src import hf
    got = hf.export_zip(max(since_ts, now - DAY))
    if got:
        data, n = got
        files.append((_write(f"{base}_hf_btc.zip", data), f"⏱ Концы окон BTC каждые 0.2 с (сутки): {n} окон"))
    cols_of = {"follow_signals": storage.FSIG_COLUMNS, "follow_his": storage.FHIS_COLUMNS,
               "follow_chain": storage.FCHAIN_COLUMNS}
    for table, title in (("follow_signals", "👣 Сигналы его почерка"), ("follow_his", "👣 Его сделки из истории"),
                         ("follow_chain", "⛓ Его сделки из блокчейна")):
        rows = storage.follow_export(table, since_ts)
        if table == "follow_chain" and S.on("followc"):        # ⛓ — всегда, даже пустой: видно, что подписка жива
            from src import chain_follow
            cap = f"{title}: {len(rows)}\n" + "\n".join(chain_follow.lines()[:6])
            files.append((_write(f"{base}_{table}.csv", _csv_bytes(cols_of[table], rows)), cap))
        elif rows:
            files.append((_write(f"{base}_{table}.csv", _csv_bytes(cols_of[table], rows)), f"{title}: {len(rows)}"))
    la = storage.lock_attempts_export(since_ts)
    if la:
        files.append((_write(f"{base}_lock_attempts.csv", _csv_bytes(storage.LOCK_COLUMNS, la)),
                      f"🔒🛡⚡🏃🧮🪂 Попытки Замка, Сейфа, Импульса, Погони, Запаса и Просадки: {len(la)}"))
    hl = storage.health_export(max(since_ts, now - 7 * DAY))
    if hl:
        files.append((_write(f"{base}_health.csv", _csv_bytes(storage.HEALTH_COLUMNS, hl)),
                      f"📡 Лента биржи и нагрузка бота поминутно (7 дней): {len(hl)} строк"))
    return files


async def send_all() -> int:
    from src import telegram_ui
    files = await asyncio.to_thread(build_files, 0)
    for path, cap in files:
        try:
            await telegram_ui.send_document(path, cap[:CAPTION_LIMIT])
        except Exception as exc:  # noqa: BLE001
            log.warning("файл %s не ушёл: %s", path, exc)
        finally:
            try:
                os.remove(path)
            except OSError:
                pass
    return len(files)


def day_summary(day: int) -> str:
    lines = [f"📅 Итог за {time.strftime('%d.%m', time.gmtime(day))} (UTC)"]
    lines += health_day_lines(day)
    for p in S.ORDER:
        t_day = S.trade_stats(day, False, p, until_ts=day + DAY)
        r_day = S.trade_stats(day, True, p, until_ts=day + DAY)
        if not t_day["bets"] and not r_day["bets"] and not S.on(p):
            continue
        lines.append(S.stats_line(f"{S.META[p]['short']} тест", t_day))
        if r_day["bets"] or S.live(p):
            lines.append(S.stats_line(f"{S.META[p]['short']} реальные", r_day))
        if p == "lock":
            lines += ["  " + x for x in S.lock_lines(day, day + DAY)]
        if p == "safe":
            lines += ["  " + x for x in S.safe_lines(day, day + DAY)]
        if p == "imp":
            lines += ["  " + x for x in S.imp_lines(day, day + DAY)]
        if p in S.CHASE:
            lines += ["  " + x for x in S.ethc_lines(day, day + DAY, p)]
        if p == "follow":
            from src import follow
            lines += ["  " + x for x in follow.lines(day, day + DAY)]
        if p == "followc":
            from src import chain_follow
            lines += ["  " + x for x in chain_follow.lines(day, day + DAY)]
    return "\n".join(lines)


def health_day_lines(day: int) -> list[str]:
    """📡 За сутки: по сокетам — доля минут, когда опоздание ленты доходило до >1 с, худшее опоздание, переподключений;
    CPU бота (90-й процентиль минут) и троттлинг."""
    rows = [dict(zip(storage.HEALTH_COLUMNS, r)) for r in storage.health_export(day) if r[0] < day + DAY]
    if not rows:
        return []
    by: dict[str, list[dict]] = {}
    for r in rows:
        by.setdefault(r["lane"], []).append(r)
    parts = []
    from src.health import lane_label, order_text
    for name, rs in sorted(by.items(), key=lambda kv: (kv[0] == "main", kv[0])):
        bad = sum(1 for r in rs if (r["lag_max"] or 0) > 1000)
        worst = max((r["lag_max"] or 0) for r in rs)
        rc = sum(r["lag_reconnects"] or 0 for r in rs)
        label = lane_label(name)
        order = order_text(rs)
        parts.append(f"{label}: опаздывала >1 с в {bad / len(rs):.0%} минут, худшее {worst / 1000:.0f} с"
                     + (f", переподключений {rc}" if rc else "") + (f" ({order})" if order else ""))
    cpu = sorted(r["cpu_pct"] for r in rows if r["cpu_pct"] is not None)
    thr = [r["throttled_pct"] for r in rows if r["throttled_pct"] is not None]
    tail = (f"; CPU бота (90% минут) ≤{cpu[min(len(cpu) - 1, int(len(cpu) * 0.9))]:.0f}%" if cpu else "") + (
        f", троттлинг до {max(thr):.0f}%" if thr and max(thr) > 0.5 else "")
    return ["📡 Лента биржи — " + "; ".join(parts) + tail]


async def daily_loop() -> None:
    """Раз в сутки в REPORT_HOUR_UTC — итог прошедших суток и файл ставок за них."""
    from src import telegram_ui
    while True:
        await asyncio.sleep(60)
        try:
            now = time.time()
            today = int(now // DAY) * DAY
            if time.gmtime(now).tm_hour < int(settings.REPORT_HOUR_UTC):
                continue
            if int(runtime_state.get("last_report_day") or 0) >= today:
                continue
            runtime_state.set("last_report_day", today)
            yday = today - DAY
            await telegram_ui.notify(day_summary(yday))
            rows = [r for r in storage.trades_export(yday) if r[1] < today]
            if rows:
                path = _write(os.path.join(settings.REPORTS_DIR, f"day_{time.strftime('%Y%m%d', time.gmtime(yday))}"
                                                                  "_trades.csv"), _csv_bytes(storage.TRADE_COLUMNS, rows))
                await telegram_ui.send_document(path, "📊 Ставки за сутки")
                os.remove(path)
        except Exception as exc:  # noqa: BLE001
            log.warning("daily report: %s", exc)
