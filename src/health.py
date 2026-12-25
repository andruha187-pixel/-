"""
Здоровье бота (v3.3.10) — чтобы видеть, почему опаздывает лента биржи.

Разбор 18.12: с 14.12 стакан и сделки приходят к боту с опозданием (медиана 0.8 с, четверть времени — дольше 4.7 с, до
20 с), а 13.12 было 25 мс. Таймеры бота при этом шли ровно (запись каждые 0.2 с — без пропусков), то есть цикл не
вставал надолго; виновата либо очередь у биржи на наш сокет (много токенов в одной подписке), либо нехватка CPU у бота
или у контейнера. Раз в минуту — строка на каждый сокет ленты в таблицу health (📤 Файлы → *_health.csv):
  опоздание ленты сверх обычного (медиана, 90-й процентиль, максимум, мс), сообщений, подключений, переподключений из-за
  опоздания; занятость цикла (на сколько опаздывает таймер 100 мс), CPU процесса (% одного ядра), нагрузка сервера (load
  за 1 мин), троттлинг CPU контейнера (% времени), лимит CPU контейнера (ядер).
v3.3.12 — ещё: худшее опоздание именно изменений стакана (pc_lag_max), сбои порядка ленты по номерам epoch/seq (gaps —
пропуски, old_deltas — изменения, пришедшие после уже включившего их снапшота, stale_snaps — снапшоты старее нашего
номера), best_bad — наш лучший bid/ask разошёлся с присланным биржей, pair_bad — стратегия нашла битую пару (ask ниже
bid или сумма ask сторон < 0.99), resyncs — просьбы о свежем снапшоте, await_max — самое долгое его ожидание (мс),
types — сколько сообщений каких типов и мегабайт пришло за минуту.
v3.3.13 — price: кто даёт цену по каждой монете («chainlink» или «exch» — биржи) и точность бирж: обычная / худшая ошибка
сверки со страйком Polymarket за 3 ч, % / сколько сверок.
"""
from __future__ import annotations
import asyncio
import logging
import os
import time
from collections import deque

from src import book_stream, storage

log = logging.getLogger("health")

PROBE_SEC = 0.1
FLUSH_SEC = 60
_loop: list[float] = []
_recent: deque = deque(maxlen=60)          # последние минуты: dict строки сводки (общие поля + сокеты)
_mark: dict = {"wall": None, "cpu": None, "thr": None, "conn": {}, "lagrc": {}}


def _read(path: str) -> str | None:
    try:
        with open(path) as fh:
            return fh.read()
    except OSError:
        return None


def throttled_usec() -> float | None:
    """Сколько мкс контейнер простоял из-за лимита CPU (cgroup v2 cpu.stat throttled_usec или v1 throttled_time)."""
    for path, key, mul in (("/sys/fs/cgroup/cpu.stat", "throttled_usec", 1.0),
                           ("/sys/fs/cgroup/cpu/cpu.stat", "throttled_time", 0.001),
                           ("/sys/fs/cgroup/cpu,cpuacct/cpu.stat", "throttled_time", 0.001)):
        raw = _read(path)
        if not raw:
            continue
        for line in raw.splitlines():
            parts = line.split()
            if len(parts) == 2 and parts[0] == key:
                try:
                    return float(parts[1]) * mul
                except ValueError:
                    return None
    return None


def cpu_limit() -> float | None:
    """Лимит CPU контейнера в ядрах (None — без лимита или не узнать)."""
    raw = _read("/sys/fs/cgroup/cpu.max")
    if raw:
        parts = raw.split()
        try:
            return None if parts[0] == "max" else float(parts[0]) / float(parts[1])
        except (ValueError, IndexError):
            return None
    q, per = _read("/sys/fs/cgroup/cpu/cpu.cfs_quota_us"), _read("/sys/fs/cgroup/cpu/cpu.cfs_period_us")
    try:
        qv, pv = float(q or -1), float(per or 0)
        return qv / pv if qv > 0 and pv > 0 else None
    except ValueError:
        return None


def _pct(xs: list[float], q: float) -> float | None:
    if not xs:
        return None
    ys = sorted(xs)
    return ys[min(len(ys) - 1, int(len(ys) * q))]


def snapshot(now: float | None = None, keep: bool = True) -> list[dict]:
    """Строки за прошедшую минуту (по одной на сокет) и сброс счётчиков. keep=False — только отметки (запуск бота:
    сокетов ещё может не быть, а первая минута — с загрузкой; в сводку не идёт)."""
    now = time.time() if now is None else now
    wall, cpu, thr = time.monotonic(), time.process_time(), throttled_usec()
    dw = wall - _mark["wall"] if _mark["wall"] is not None else None
    cpu_pct = (cpu - _mark["cpu"]) / dw * 100 if dw and _mark["cpu"] is not None else None
    thr_pct = ((thr - _mark["thr"]) / (dw * 1e6) * 100 if dw and thr is not None and _mark["thr"] is not None
               else None)
    _mark.update(wall=wall, cpu=cpu, thr=thr)
    loop = list(_loop)
    _loop.clear()
    try:
        load1 = os.getloadavg()[0]
    except (OSError, AttributeError):
        load1 = None
    common = dict(ts=int(now), cpu_pct=_r(cpu_pct), loop_p50=_r(_pct(loop, 0.5)), loop_p90=_r(_pct(loop, 0.9)),
                  loop_max=_r(max(loop) if loop else None), load1=_r(load1, 2), throttled_pct=_r(thr_pct),
                  cpu_limit=_r(cpu_limit(), 2))
    rows = []
    for st in book_stream.lane_stats(int((now - FLUSH_SEC) * 1000), int(now * 1000)):
        name = st["lane"]
        if name == book_stream.MAIN and not st["tokens"] and not st["connects"]:
            continue                                     # v3.3.16: общий сокет не открывали — слушать на нём нечего
        cnt, prev = st.get("cnt") or {}, _mark.setdefault("cnt", {}).get(name, {})
        d = {k: v - prev.get(k, 0) for k, v in cnt.items()}
        _mark["cnt"][name] = dict(cnt)
        rows.append(dict(common, lane=name, up=int(st["up"]), tokens=st["tokens"], msgs=st["msgs"],
                         lag_p50=_r(st["lag_p50"]), lag_p90=_r(st["lag_p90"]), lag_max=_r(st["lag_max"]),
                         base_ms=_r(st["base_ms"]), connects=st["connects"] - _mark["conn"].get(name, 0),
                         lag_reconnects=st["lag_reconnects"] - _mark["lagrc"].get(name, 0),
                         # v3.3.12: порядок ленты и пересборки стакана за минуту
                         pc_lag_max=_r(st.get("pc_lag_max")),
                         gaps=d.get("gaps", 0) + d.get("epoch", 0) + d.get("noseq", 0),
                         old_deltas=d.get("old_deltas", 0), stale_snaps=d.get("stale_snaps", 0),
                         best_bad=d.get("best_bad", 0), pair_bad=d.get("pair_bad", 0), resyncs=d.get("resyncs", 0),
                         await_max=_r(st.get("await_max")), types=book_stream.types_text(d)))
        _mark["conn"][name], _mark["lagrc"][name] = st["connects"], st["lag_reconnects"]
    if rows:
        from src import exch_feed
        rows[0]["price"] = exch_feed.health_text()
    if keep:
        _recent.append({"common": common, "lanes": rows})
    return rows


def _r(x, nd: int = 1):
    return None if x is None else round(float(x), nd)


async def run_forever() -> None:
    snapshot(keep=False)                         # отметки для первой минуты (v3.3.11: в сводку не идёт)
    last = time.monotonic()
    while True:
        t0 = time.perf_counter()
        await asyncio.sleep(PROBE_SEC)
        _loop.append(max(0.0, (time.perf_counter() - t0 - PROBE_SEC) * 1000))
        if time.monotonic() - last >= FLUSH_SEC:
            last = time.monotonic()
            try:
                storage.health_save(snapshot())
            except Exception as exc:  # noqa: BLE001 — здоровье не должно мешать торговле
                log.debug("health: %s", exc)


def lane_label(name: str) -> str:
    """«btc:5m» → «BTC 5m», общий сокет → «остальное»."""
    if name == book_stream.MAIN:
        return "остальное"
    coin, _, tf = name.partition(":")
    return f"{coin.upper()} {tf}".strip()


def lines(minutes: int = 10) -> list[str]:
    """Сводка за последние minutes минут для экранов: опоздание ленты по сокетам, CPU, цикл, троттлинг."""
    recent = list(_recent)[-minutes:]
    if not recent or not any(m["lanes"] for m in recent):
        return ["📡 Лента биржи: сводка будет через минуту после запуска"]
    by_lane: dict[str, list[dict]] = {}
    for m in recent:
        for r in m["lanes"]:
            by_lane.setdefault(r["lane"], []).append(r)
    parts = []
    for name, rs in by_lane.items():
        worst = max((r["lag_max"] or 0) for r in rs)
        p50 = _pct([r["lag_p50"] for r in rs if r["lag_p50"] is not None], 0.5)
        rc = sum(r["lag_reconnects"] or 0 for r in rs)
        label = lane_label(name)
        parts.append(f"{label} — обычно +{(p50 or 0) / 1000:.1f} с, худшее +{worst / 1000:.1f} с"
                     + (f", переподключений {rc}" if rc else ""))
    out = [f"📡 Лента биржи за {len(recent)} мин (опоздание сверх обычного): " + "; ".join(parts)]
    order = order_text([r for rs in by_lane.values() for r in rs])
    if order:
        out.append("🧩 Порядок ленты: " + order)
    c = recent[-1]["common"]
    cpus = sorted(m["common"]["cpu_pct"] for m in recent if m["common"]["cpu_pct"] is not None)
    thr = [m["common"]["throttled_pct"] for m in recent if m["common"]["throttled_pct"] is not None]
    loops = [m["common"]["loop_p90"] for m in recent if m["common"]["loop_p90"] is not None]
    tail = []
    if cpus:
        tail.append(f"CPU бота обычно {cpus[len(cpus) // 2]:.0f}% ядра, до {cpus[-1]:.0f}%")
    if c.get("cpu_limit"):
        tail.append(f"лимит контейнера {c['cpu_limit']:g} ядра")
    if thr and max(thr) > 0.5:
        tail.append(f"троттлинг до {max(thr):.0f}% времени")
    if loops:
        tail.append(f"цикл опаздывает до {max(loops):.0f} мс")
    if c.get("load1") is not None:
        cores = os.cpu_count()
        tail.append(f"нагрузка сервера {c['load1']:g}" + (f" (ядер {cores}: больше {cores} — очередь на CPU)"
                                                          if cores else ""))
    if tail:
        out.append("🖥 " + ", ".join(tail))
    return out


# stale_snaps (снапшоты старее нашего номера) — обычное дело, их десятки тысяч в день: пропускаем молча, видно только в csv
ORDER_FIELDS = (("gaps", "пропусков номеров"), ("best_bad", "расхождений с биржей"), ("pair_bad", "битых пар"),
                ("resyncs", "пересборок"))


def order_text(rows: list[dict]) -> str:
    """v3.3.12: сбои порядка ленты по строкам здоровья → «пропусков номеров 2, пересборок 3; ждали до 0.4 с» ("" — сбоев
    не было). «Старые» изменения и снапшоты (их уже перекрыли более новые) — обычное дело, их не показываем."""
    parts = [f"{label} {n}" for key, label in ORDER_FIELDS if (n := sum(int(r.get(key) or 0) for r in rows))]
    waits = [r["await_max"] for r in rows if r.get("await_max") is not None]
    if not parts:
        return ""
    return ", ".join(parts) + (f"; свежий снапшот ждали до {max(waits) / 1000:.1f} с" if waits else "")


def worst_lag_ms(minutes: int = 10) -> float:
    """Худшее опоздание ленты (мс сверх обычного) за последние минуты — для предупреждения на главном экране."""
    return max((r["lag_max"] or 0 for m in list(_recent)[-minutes:] for r in m["lanes"]), default=0.0)
