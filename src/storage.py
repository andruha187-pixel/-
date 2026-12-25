"""
SQLite-хранилище бота стратегий:
  bot_settings — настройки из Telegram (ключ → значение);
  windows      — окна 5m BTC и ETH: страйк, путь [секунд до конца, ask UP, ask DOWN, цена Chainlink, ATR, bid UP,
                 bid DOWN, объём ask UP, объём ask DOWN, объём bid UP, объём bid DOWN] и исходы (pre — стакан до открытия,
                 с v3.3.16 не пишется);
  trades       — ставки всех стратегий (тестовые и реальные), одна на окно и стратегию; hedge_* — купленная другая сторона
                 (🛡 переворот, 🛑 стоп): $, акций, цена, комиссия, за сколько секунд до конца; plan_rest и part2_* — вход
                 частями убранного 👣 Следа;
  follow_his   — сделки кошелька hanbaoji888 из публичной истории (для 🧾 сверки ⛓);
  follow_chain — ⛓ След-блокчейн: его сделки из событий OrderFilled биржи на Polygon (блок, время блока, tx, сторона,
                 цена, размер, за сколько секунд до конца, насколько позже потока биржи пришло — ws_lag, что сделал
                 бот; «🔎 до подключения» — нашла проверка при подключении, «🕳 пропущено подпиской» — нашла сверка;
                 src — кто принёс событие первым: подписка или ⚡ опрос узла);
  windows4h, hf_windows, follow_signals — от убранных частей (окна 4h, запись концов окон, 👣 След): сами таблицы остаются,
                 чтобы прошлая версия узнала базу при откате, записи окон стёрты (clean_retired);
  lock_attempts — каждая попытка входа 🛡 Сейфа, ⚡ Импульса, 🏃 Погони, 🧮 и 🪂 (колонка strategy): тест/реально, предподписанный ордер
                 или обычный, задержка ответа биржи, исполнилось ли и по какой цене, ask через 0.5 и 1 с после сигнала
                 (держится ли цена), у 🛡 — запас Z по Chainlink и по быстрым ценам бирж (z, z_fast).
В windows ещё k_twap / end_twap — средняя Chainlink за 60 с до старта и за последние 60 с окна (по ним Polymarket
решает исход).
"""
from __future__ import annotations
import json
import logging
import os
import shutil
import sqlite3
import tempfile
import time
from contextlib import contextmanager

from config import settings

_SCHEMA = """
CREATE TABLE IF NOT EXISTS bot_settings (
    key TEXT PRIMARY KEY,
    value TEXT
);

CREATE TABLE IF NOT EXISTS windows (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    asset TEXT NOT NULL,
    start_ts INTEGER NOT NULL,
    slug TEXT,
    strike REAL,
    path TEXT,
    pre TEXT,
    cl_end REAL,
    early_outcome TEXT,
    outcome TEXT,
    k_twap REAL,
    end_twap REAL,
    UNIQUE(asset, start_ts)
);
CREATE INDEX IF NOT EXISTS idx_windows_start ON windows(start_ts);

CREATE TABLE IF NOT EXISTS windows4h (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    asset TEXT NOT NULL,
    start_ts INTEGER NOT NULL,
    slug TEXT,
    strike REAL,
    path TEXT,
    outcome TEXT,
    UNIQUE(asset, start_ts)
);

CREATE TABLE IF NOT EXISTS trades (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts INTEGER NOT NULL,
    strategy TEXT NOT NULL,
    asset TEXT,
    tf TEXT,
    start_ts INTEGER,
    end_ts INTEGER,
    slug TEXT,
    side TEXT,
    token_id TEXT,
    t_left REAL,
    price_now REAL,
    strike REAL,
    dist_pct REAL,
    dist_atr REAL,
    mom_pct REAL,
    ask REAL,
    price REAL,
    size_usdc REAL,
    shares REAL,
    fee_usdc REAL,
    dry_run INTEGER,
    status TEXT,
    order_id TEXT,
    outcome TEXT,
    pnl_usdc REAL,
    settled_ts INTEGER,
    note TEXT,
    plan_rest REAL,
    part2_usdc REAL,
    part2_price REAL,
    part2_t_left REAL,
    hedge_usdc REAL,
    hedge_shares REAL,
    hedge_price REAL,
    hedge_fee REAL,
    hedge_t_left REAL,
    UNIQUE(strategy, asset, start_ts, dry_run)
);
CREATE INDEX IF NOT EXISTS idx_trades_ts ON trades(ts);

CREATE TABLE IF NOT EXISTS lock_attempts (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL NOT NULL,
    asset TEXT,
    start_ts INTEGER,
    try_no INTEGER,
    mode TEXT,
    path TEXT,
    side TEXT,
    t_left REAL,
    ask REAL,
    cap REAL,
    usdc REAL,
    k_twap REAL,
    f_twap REAL,
    price_now REAL,
    gap_pct REAL,
    flip_pct REAL,
    latency_ms REAL,
    since_signal_ms REAL,
    filled_usdc REAL,
    filled_shares REAL,
    fill_price REAL,
    status TEXT,
    error TEXT,
    ask_after_05 REAL,
    ask_after_1 REAL
);
CREATE INDEX IF NOT EXISTS idx_lock_ts ON lock_attempts(ts);

CREATE TABLE IF NOT EXISTS follow_signals (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL NOT NULL,
    trade_ts REAL,
    asset TEXT,
    tf TEXT,
    start_ts INTEGER,
    side TEXT,
    token_id TEXT,
    price REAL,
    size REAL,
    t_left REAL,
    leader TEXT,
    gap_pct REAL,
    ask REAL,
    action TEXT,
    trade_id INTEGER,
    confirmed INTEGER,
    his_id INTEGER
);
CREATE INDEX IF NOT EXISTS idx_follow_sig_ts ON follow_signals(ts);

CREATE TABLE IF NOT EXISTS follow_his (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    trade_ts REAL NOT NULL,
    seen_ts REAL,
    delay_sec REAL,
    asset TEXT,
    tf TEXT,
    start_ts INTEGER,
    slug TEXT,
    side TEXT,
    token_id TEXT,
    price REAL,
    size REAL,
    tx TEXT,
    t_left REAL,
    signal_id INTEGER,
    UNIQUE(tx, token_id, size, price, trade_ts)
);
CREATE INDEX IF NOT EXISTS idx_follow_his_ts ON follow_his(trade_ts);

CREATE TABLE IF NOT EXISTS follow_chain (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL NOT NULL,
    block_ts REAL,
    block INTEGER,
    tx TEXT,
    log_index INTEGER,
    exchange TEXT,
    role TEXT,
    asset TEXT,
    tf TEXT,
    start_ts INTEGER,
    side TEXT,
    order_side TEXT,
    token_id TEXT,
    price REAL,
    size REAL,
    t_left REAL,
    ws_lag REAL,
    leader TEXT,
    ask REAL,
    action TEXT,
    trade_id INTEGER,
    src TEXT,
    UNIQUE(tx, log_index)
);
CREATE INDEX IF NOT EXISTS idx_follow_chain_ts ON follow_chain(ts);

CREATE TABLE IF NOT EXISTS hf_windows (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    asset TEXT NOT NULL,
    tf TEXT NOT NULL,
    start_ts INTEGER NOT NULL,
    path TEXT,
    trades TEXT,
    UNIQUE(asset, tf, start_ts)
);
"""

# v3.3.10: здоровье бота раз в минуту — по строке на сокет ленты биржи (health.py). Отдельный файл health.db рядом с
# базой: новая таблица в основной базе сделала бы её «чужой» для прошлых версий (откат на v3.3.9 завёл бы пустую базу).
HEALTH_DB_NAME = "health.db"
_HEALTH_SCHEMA = """CREATE TABLE IF NOT EXISTS health (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts INTEGER NOT NULL,
    lane TEXT NOT NULL,
    up INTEGER,
    tokens INTEGER,
    msgs INTEGER,
    lag_p50 REAL,
    lag_p90 REAL,
    lag_max REAL,
    base_ms REAL,
    connects INTEGER,
    lag_reconnects INTEGER,
    cpu_pct REAL,
    loop_p50 REAL,
    loop_p90 REAL,
    loop_max REAL,
    load1 REAL,
    throttled_pct REAL,
    cpu_limit REAL
);
CREATE INDEX IF NOT EXISTS idx_health_ts ON health(ts);
"""
# v3.3.12 — колонки health.db, добавленные позже (своя база: на главную не влияет): худшее опоздание изменений стакана;
# за минуту — пропуски номеров ленты, изменения старее снапшота, снапшоты старее нашего номера, расхождения лучших цен с
# биржей, битые пары по проверке стратегий, просьбы о свежем снапшоте, самое долгое ожидание его (мс), типы сообщений
HEALTH_LATER_COLUMNS = (("pc_lag_max", "REAL"), ("gaps", "INTEGER"), ("old_deltas", "INTEGER"),
                        ("stale_snaps", "INTEGER"), ("best_bad", "INTEGER"), ("pair_bad", "INTEGER"),
                        ("resyncs", "INTEGER"), ("await_max", "REAL"), ("types", "TEXT"),
                        ("price", "TEXT"))           # v3.3.13: кто даёт цену по монетам и её точность (в первой строке минуты)
HEALTH_COLUMNS = ["ts", "lane", "up", "tokens", "msgs", "lag_p50", "lag_p90", "lag_max", "base_ms", "connects",
                  "lag_reconnects", "cpu_pct", "loop_p50", "loop_p90", "loop_max", "load1", "throttled_pct", "cpu_limit",
                  *[c for c, _ in HEALTH_LATER_COLUMNS]]

# Колонки, добавленные после первой версии: у базы со старой схемой — ALTER TABLE при запуске
TRADE_GUARD_COLUMNS = ("plan_rest", "part2_usdc", "part2_price", "part2_t_left", "hedge_usdc", "hedge_shares",
                       "hedge_price", "hedge_fee", "hedge_t_left")
TRADE_LATER_COLUMNS = ("z",)                                   # 🛡 Сейф: запас Z в момент входа
LOCK_LATER_COLUMNS = (("strategy", "TEXT"), ("z", "REAL"), ("z_fast", "REAL"),   # попытки 🛡 — в той же таблице
                      # v3.3.6 (⚡ и все реальные ордера): стакан прямо перед отправкой — лучший ask, объём на нём (акций),
                      # возраст стакана (мс) — видно, ушла ли цена ещё до ордера или стакан был старый
                      ("ask_send", "REAL"), ("ask_size", "REAL"), ("book_age_ms", "REAL"),
                      # v3.3.10 — разбор «не исполнился»: 3 лучших уровня asks перед ордером, на сколько мс наш стакан
                      # отстаёт от отметок биржи; после отказа — наш стакан, стакан биржи по REST (и через сколько мс
                      # пришёл), сделки других по токену от −0.5 с до ответа REST
                      ("asks3", "TEXT"), ("feed_lag_ms", "REAL"), ("ws_asks3_after", "TEXT"), ("rest_asks3", "TEXT"),
                      ("rest_ms", "REAL"), ("trades_near", "TEXT"),
                      # v3.3.14 — 🏃 Погоня-3: ask через 0.1/0.2/0.3/0.5/1 с после сигнала, «0.1:0.55 0.2:0.6 …»
                      ("ask_path", "TEXT"))
_MIGRATIONS = {"windows": (("k_twap", "REAL"), ("end_twap", "REAL")),
               "trades": tuple((c, "REAL") for c in TRADE_GUARD_COLUMNS + TRADE_LATER_COLUMNS),
               "lock_attempts": LOCK_LATER_COLUMNS,
               "follow_chain": (("block_ts", "REAL"),          # v3.3.1: время блока события
                                ("src", "TEXT"))}              # v3.3.2: кто принёс первым — подписка / опрос / …


@contextmanager
def _conn():
    os.makedirs(os.path.dirname(settings.DB_PATH) or ".", exist_ok=True)
    conn = sqlite3.connect(settings.DB_PATH, timeout=30)
    try:
        yield conn
        conn.commit()
    finally:
        conn.close()


# True, если при этом запуске файла базы ещё не было (создана с нуля). При каждом деплое без постоянного тома
# на /app/data так и будет — настройки и история пропадают.
DB_WAS_NEW = False
# (чужой файл, наш файл, почему) — если по DB_PATH лежала база другого бота и мы завели свою рядом; иначе None
DB_SWITCHED: tuple | None = None
_OUR_TABLES = {"bot_settings", "windows", "windows4h", "trades", "lock_attempts", "follow_signals", "follow_his",
               "follow_chain", "hf_windows"}
ALT_DB_NAMES = ("strategies_bot.db", "strategies_bot_2.db", "strategies_bot_3.db")


def _required() -> dict[str, set]:
    """Колонки, без которых таблица не наша (колонки из _MIGRATIONS добавляются сами — их не требуем)."""
    later = {t: {c for c, _typ in cols} for t, cols in _MIGRATIONS.items()}
    return {"bot_settings": {"key", "value"},
            "windows": set(WINDOW_COLUMNS) - later.get("windows", set()),
            "windows4h": set(W4_COLUMNS), "trades": set(TRADE_COLUMNS) - later.get("trades", set()),
            "lock_attempts": set(LOCK_COLUMNS) - later.get("lock_attempts", set()),
            "follow_signals": set(FSIG_COLUMNS), "follow_his": set(FHIS_COLUMNS),
            "follow_chain": set(FCHAIN_COLUMNS) - later.get("follow_chain", set()),
            "hf_windows": {"asset", "tf", "start_ts", "path", "trades"}}


def foreign_reason(path: str) -> str | None:
    """Почему файл базы — не наш (лежит база другого бота): незнакомые таблицы или у наших таблиц не те колонки.
    None — файла нет, он пустой или это наша база (в том числе прошлой версии)."""
    if not os.path.exists(path):
        return None
    try:
        con = sqlite3.connect(path, timeout=30)
    except sqlite3.Error as exc:
        return f"файл не открывается: {exc}"
    try:
        tables = {r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        extra = sorted(t for t in tables if t not in _OUR_TABLES and not t.startswith("sqlite_"))
        if extra:
            return "таблицы другого бота: " + ", ".join(extra[:5]) + ("…" if len(extra) > 5 else "")
        for table, need in _required().items():
            if table in tables:
                have = {r[1] for r in con.execute(f"PRAGMA table_info({table})")}
                miss = sorted(need - have, key=lambda c: (c != "strategy", c))   # самое говорящее — первым
                if miss:
                    return f"в таблице {table} нет колонок {', '.join(miss[:4])}" + ("…" if len(miss) > 4 else "")
    except sqlite3.DatabaseError as exc:
        return f"файл не читается как база: {exc}"
    finally:
        con.close()
    return None


def init_db():
    """Создать таблицы. Если по DB_PATH лежит база другого бота (бывает, когда приложение Coolify с постоянным томом
    раньше запускало другой бот), её не трогаем: заводим свою рядом (ALT_DB_NAMES) и помечаем в DB_SWITCHED."""
    global DB_WAS_NEW, DB_SWITCHED
    DB_SWITCHED = None
    why = foreign_reason(settings.DB_PATH)
    if why:
        folder = os.path.dirname(settings.DB_PATH) or "."
        alt = None
        for name in ALT_DB_NAMES:
            cand = os.path.join(folder, name)
            if os.path.abspath(cand) != os.path.abspath(settings.DB_PATH) and not foreign_reason(cand):
                alt = cand
                break
        if alt is None:
            raise RuntimeError(f"{settings.DB_PATH}: база другого бота ({why}), и запасные имена заняты — задай DB_PATH")
        logging.getLogger("storage").warning("%s — база другого бота (%s); не трогаю, моя база: %s",
                                             settings.DB_PATH, why, alt)
        DB_SWITCHED = (settings.DB_PATH, alt, why)
        settings.DB_PATH = alt
    DB_WAS_NEW = not os.path.exists(settings.DB_PATH)
    with _conn() as conn:
        conn.executescript(_SCHEMA)
        for table, cols in _MIGRATIONS.items():
            have = {r[1] for r in conn.execute(f"PRAGMA table_info({table})").fetchall()}
            for name, typ in cols:
                if name not in have:
                    conn.execute(f"ALTER TABLE {table} ADD COLUMN {name} {typ}")


def get_all_settings() -> dict[str, str]:
    with _conn() as conn:
        return {k: v for k, v in conn.execute("SELECT key, value FROM bot_settings").fetchall()}


def get_setting(key: str) -> str | None:
    with _conn() as conn:
        row = conn.execute("SELECT value FROM bot_settings WHERE key = ?", (key,)).fetchone()
    return row[0] if row else None


def set_setting(key: str, value) -> None:
    with _conn() as conn:
        conn.execute("INSERT INTO bot_settings (key, value) VALUES (?, ?) "
                     "ON CONFLICT(key) DO UPDATE SET value = excluded.value", (key, str(value)))


# ------------------------------------------------------------ окна 5m ----

WINDOW_COLUMNS = ["id", "asset", "start_ts", "slug", "strike", "path", "pre", "cl_end", "early_outcome", "outcome",
                  "k_twap", "end_twap"]
_WINDOW_FIELDS = set(WINDOW_COLUMNS) - {"id", "asset", "start_ts"}


def window_upsert(asset: str, start_ts: int, **fields) -> None:
    bad = set(fields) - _WINDOW_FIELDS
    if bad:
        raise ValueError(f"неизвестные поля: {bad}")
    with _conn() as conn:
        conn.execute("INSERT OR IGNORE INTO windows (asset, start_ts) VALUES (?, ?)", (asset, int(start_ts)))
        if fields:
            cols = sorted(fields)
            conn.execute(f"UPDATE windows SET {', '.join(f'{c} = ?' for c in cols)} WHERE asset = ? AND start_ts = ?",
                         [fields[c] for c in cols] + [asset, int(start_ts)])


def window_get(asset: str, start_ts: int) -> dict | None:
    cols = [c for c in WINDOW_COLUMNS if c not in ("path", "pre")]
    with _conn() as conn:
        row = conn.execute(f"SELECT {', '.join(cols)} FROM windows WHERE asset = ? AND start_ts = ?",
                           (asset, int(start_ts))).fetchone()
    return dict(zip(cols, row)) if row else None


def window_outcome(asset: str, start_ts: int, early_ok: bool = False) -> str | None:
    """Официальный исход окна; early_ok — если его ещё нет, то ранний (стакан последних секунд / Chainlink)."""
    w = window_get(asset, start_ts)
    if not w:
        return None
    return w["outcome"] or (w["early_outcome"] if early_ok else None)


def windows_unresolved(ended_before: int, since_ts: int, limit: int = 40) -> list[tuple[str, int, str]]:
    with _conn() as conn:
        return conn.execute(
            "SELECT asset, start_ts, slug FROM windows WHERE outcome IS NULL AND slug IS NOT NULL "
            "AND start_ts >= ? AND start_ts + 300 < ? ORDER BY start_ts DESC LIMIT ?",
            (since_ts, ended_before, limit)).fetchall()


def windows_trim(before_ts: int) -> int:
    """Стереть путь у окон старше before_ts (страйк и исходы остаются)."""
    with _conn() as conn:
        return conn.execute("UPDATE windows SET path = NULL WHERE start_ts < ? AND path IS NOT NULL",
                            (int(before_ts),)).rowcount


CLEANED: tuple | None = None         # (было МБ, стало МБ) — если clean_retired чистила базу при этом запуске


def clean_retired() -> tuple | None:
    """v3.3.16, один раз при запуске: стереть записи, которыми больше никто не пользуется — концы окон BTC каждые 0.2 с,
    окна 4h, стакан до открытия, путь окон убранных монет — и вернуть место диску. Ставки, настройки, страйки и исходы не
    трогаем. Не вышло (базу держит прошлая копия бота, мало места) — попробуем при следующем запуске."""
    global CLEANED
    if get_setting("migr_clean_1225"):
        return None
    before = os.path.getsize(settings.DB_PATH)
    marks = ", ".join("?" for _ in settings.ASSETS)
    with _conn() as conn:
        conn.execute("DELETE FROM hf_windows")
        conn.execute("UPDATE windows4h SET path = NULL WHERE path IS NOT NULL")
        conn.execute(f"UPDATE windows SET path = NULL, pre = NULL WHERE asset NOT IN ({marks}) "
                     "AND (path IS NOT NULL OR pre IS NOT NULL)", list(settings.ASSETS))
        conn.execute("UPDATE windows SET pre = NULL WHERE pre IS NOT NULL")
    con = sqlite3.connect(settings.DB_PATH, timeout=30)
    try:
        page, total, free = (con.execute(f"PRAGMA {x}").fetchone()[0] for x in ("page_size", "page_count",
                                                                                "freelist_count"))
        need = 3 * page * (total - free) + 50_000_000                  # VACUUM пишет копию живых данных и журнал
        room = min(shutil.disk_usage(d).free for d in (os.path.dirname(settings.DB_PATH) or ".", tempfile.gettempdir()))
        if free * page > 20_000_000 and room > need:
            con.execute("VACUUM")
    finally:
        con.close()
    set_setting("migr_clean_1225", 1)
    after = os.path.getsize(settings.DB_PATH)
    if before - after > 1_000_000:
        CLEANED = (before / 1e6, after / 1e6)
    return CLEANED


def windows_export(since_ts: int, until_ts: int | None = None) -> list[tuple]:
    marks = ", ".join("?" for _ in settings.ASSETS)
    q = f"SELECT {', '.join(WINDOW_COLUMNS)} FROM windows WHERE asset IN ({marks}) AND start_ts >= ?"
    args: list = [*settings.ASSETS, int(since_ts)]
    if until_ts is not None:
        q += " AND start_ts < ?"
        args.append(int(until_ts))
    with _conn() as conn:
        return conn.execute(q + " ORDER BY start_ts, asset", args).fetchall()


def windows_first_ts() -> int | None:
    with _conn() as conn:
        row = conn.execute("SELECT MIN(start_ts) FROM windows").fetchone()
    return int(row[0]) if row and row[0] is not None else None


def windows_count(since_ts: int) -> dict:
    with _conn() as conn:
        row = conn.execute("SELECT COUNT(*), SUM(strike IS NOT NULL), SUM(early_outcome IS NOT NULL), "
                           "SUM(outcome IS NOT NULL) FROM windows WHERE start_ts >= ?", (int(since_ts),)).fetchone()
    keys = ("windows", "striked", "early", "official")
    return {k: int(v or 0) for k, v in zip(keys, row)}


# ------------------------------------------------------------ окна 4h ----

W4_COLUMNS = ["id", "asset", "start_ts", "slug", "strike", "path", "outcome"]          # таблица осталась от v3.3.15


# ------------------------------------------------------------- ставки ----

TRADE_COLUMNS = [
    "id", "ts", "strategy", "asset", "tf", "start_ts", "end_ts", "slug", "side", "token_id", "t_left", "price_now",
    "strike", "dist_pct", "dist_atr", "mom_pct", "ask", "price", "size_usdc", "shares", "fee_usdc", "dry_run",
    "status", "order_id", "outcome", "pnl_usdc", "settled_ts", "note", *TRADE_GUARD_COLUMNS, *TRADE_LATER_COLUMNS,
]
_TRADE_UPDATABLE = {"price", "size_usdc", "shares", "fee_usdc", "note", *TRADE_GUARD_COLUMNS}


def trade_update(trade_id: int, **f) -> None:
    """Дописать ставку (хедж). Только поля из _TRADE_UPDATABLE."""
    bad = set(f) - _TRADE_UPDATABLE
    if bad:
        raise ValueError(f"неизвестные поля: {bad}")
    if not f:
        return
    cols = list(f)
    with _conn() as conn:
        conn.execute(f"UPDATE trades SET {', '.join(f'{c} = ?' for c in cols)} WHERE id = ?",
                     [f[c] for c in cols] + [int(trade_id)])


def trade_get(trade_id: int) -> dict | None:
    rows = _rows("id = ?", [int(trade_id)])
    return rows[0] if rows else None


def trade_log(**f) -> int | None:
    """Записать ставку. None — по этому окну у стратегии такая ставка уже есть."""
    cols = [c for c in TRADE_COLUMNS if c in f and c != "id"]
    with _conn() as conn:
        cur = conn.execute(f"INSERT OR IGNORE INTO trades ({', '.join(cols)}) "
                           f"VALUES ({', '.join('?' for _ in cols)})", [f[c] for c in cols])
        return cur.lastrowid if cur.rowcount else None


def trade_exists(strategy: str, asset: str, start_ts: int, dry_run: bool | None = None) -> bool:
    q = "SELECT 1 FROM trades WHERE strategy = ? AND asset = ? AND start_ts = ?"
    args: list = [strategy, asset, int(start_ts)]
    if dry_run is not None:
        q += " AND dry_run = ?"
        args.append(int(bool(dry_run)))
    with _conn() as conn:
        return conn.execute(q + " LIMIT 1", args).fetchone() is not None


def _rows(where: str, args: list) -> list[dict]:
    with _conn() as conn:
        rows = conn.execute(f"SELECT {', '.join(TRADE_COLUMNS)} FROM trades WHERE {where}", args).fetchall()
    return [dict(zip(TRADE_COLUMNS, r)) for r in rows]


def trades_open(ended_before: int) -> list[dict]:
    return _rows("outcome IS NULL AND end_ts < ? ORDER BY end_ts", [int(ended_before)])


def trade_settle(trade_id: int, outcome: str, pnl_usdc: float) -> bool:
    with _conn() as conn:
        cur = conn.execute("UPDATE trades SET outcome = ?, pnl_usdc = ?, settled_ts = ? WHERE id = ? AND outcome IS NULL",
                           (outcome, pnl_usdc, int(time.time()), trade_id))
        return cur.rowcount > 0


_GROUP = {"follow": ("follow", "follow15"),     # 👣 (убрана): ставки окон 5m и 15m — одна стратегия на экране
          "followc": ("followc", "followc15"),  # ⛓ — так же
          "zap": ("zap", "zaph")}               # 🧮: ставка и ➕ докупка


def trades_since(since_ts: int, strategy: str | None = None) -> list[dict]:
    if strategy:
        names = _GROUP.get(strategy, (strategy,))
        return _rows(f"ts >= ? AND strategy IN ({', '.join('?' for _ in names)}) ORDER BY ts",
                     [int(since_ts), *names])
    return _rows("ts >= ? ORDER BY ts", [int(since_ts)])


# ------------------------------------------------- ⛓ Разгон (v3.3.16) ----
# Забеги лежат в bot_settings (JSON), а не в новой таблице: с незнакомой таблицей прошлая версия бота приняла бы базу за
# чужую (foreign_reason) и при откате начала бы с пустой.

ROLL_COLUMNS = ["id", "dry_run", "start_ts", "after_id", "start_usdc", "end_ts", "end_usdc", "peak_usdc", "bets", "result"]
ROLLS_KEEP = 300


def _roll_key(dry_run: bool) -> str:
    return "rolls_test" if dry_run else "rolls_real"


def _rolls_all(dry_run: bool) -> list[dict]:
    try:
        got = json.loads(get_setting(_roll_key(dry_run)) or "[]")
        return [{c: r.get(c) for c in ROLL_COLUMNS} for r in got if isinstance(r, dict)]
    except (TypeError, ValueError):
        return []


def rolls(dry_run: bool, limit: int = 100) -> list[dict]:
    """Забеги ⛓ Разгона (тест или реал), новые — первыми."""
    return _rolls_all(dry_run)[::-1][:limit]


def roll_new(dry_run: bool, start_usdc: float, now: int) -> dict:
    """Новый забег: его ставки — те, что запишутся после этого момента (id больше after_id)."""
    rows = _rolls_all(dry_run)
    with _conn() as conn:
        last = conn.execute("SELECT COALESCE(MAX(id), 0) FROM trades").fetchone()[0]
    row = dict.fromkeys(ROLL_COLUMNS)
    row.update(id=(rows[-1]["id"] if rows else 0) + 1, dry_run=int(bool(dry_run)), start_ts=int(now), after_id=int(last),
               start_usdc=float(start_usdc), peak_usdc=float(start_usdc))
    set_setting(_roll_key(dry_run), json.dumps((rows + [row])[-ROLLS_KEEP:], ensure_ascii=False))
    return row


def roll_update(dry_run: bool, roll_id: int, **f) -> None:
    rows = _rolls_all(dry_run)
    for r in rows:
        if r["id"] == roll_id:
            r.update({k: v for k, v in f.items() if k in ROLL_COLUMNS and k != "id"})
    set_setting(_roll_key(dry_run), json.dumps(rows, ensure_ascii=False))


def rolls_export() -> list[tuple]:
    return [tuple(r[c] for c in ROLL_COLUMNS) for dry in (False, True) for r in _rolls_all(dry)]


def trades_after(strategy: str, dry_run: bool, after_id: int) -> list[dict]:
    return _rows("strategy = ? AND dry_run = ? AND id > ? ORDER BY id", [strategy, int(bool(dry_run)), int(after_id)])


def trades_export(since_ts: int) -> list[tuple]:
    with _conn() as conn:
        return conn.execute(f"SELECT {', '.join(TRADE_COLUMNS)} FROM trades WHERE ts >= ? ORDER BY ts",
                            (int(since_ts),)).fetchall()


# --------------------------------------------------- попытки входа ----

LOCK_COLUMNS = ["id", "ts", "asset", "start_ts", "try_no", "mode", "path", "side", "t_left", "ask", "cap", "usdc",
                "k_twap", "f_twap", "price_now", "gap_pct", "flip_pct", "latency_ms", "since_signal_ms", "filled_usdc",
                "filled_shares", "fill_price", "status", "error", "ask_after_05", "ask_after_1",
                *(c for c, _typ in LOCK_LATER_COLUMNS)]
_LOCK_FIELDS = set(LOCK_COLUMNS) - {"id"}


def _strategy_filter(strategy: str | None) -> tuple[str, list]:
    """Без strategy — попытки 🔒 Замка первых версий (сама стратегия убрана в v3.3.16)."""
    if not strategy:
        return "", []
    if strategy == "lock":
        return " AND (strategy IS NULL OR strategy = 'lock')", []
    return " AND strategy = ?", [strategy]


def lock_attempt_log(**f) -> int:
    bad = set(f) - _LOCK_FIELDS
    if bad:
        raise ValueError(f"неизвестные поля: {bad}")
    cols = sorted(f)
    with _conn() as conn:
        cur = conn.execute(f"INSERT INTO lock_attempts ({', '.join(cols)}) VALUES ({', '.join('?' for _ in cols)})",
                           [f[c] for c in cols])
        return int(cur.lastrowid)


def lock_attempt_update(attempt_id: int, **f) -> None:
    bad = set(f) - _LOCK_FIELDS
    if bad:
        raise ValueError(f"неизвестные поля: {bad}")
    if not f:
        return
    cols = sorted(f)
    with _conn() as conn:
        conn.execute(f"UPDATE lock_attempts SET {', '.join(f'{c} = ?' for c in cols)} WHERE id = ?",
                     [f[c] for c in cols] + [int(attempt_id)])


def lock_attempts(since_ts: float = 0, mode: str | None = None, until_ts: float | None = None,
                  strategy: str | None = None) -> list[dict]:
    """Попытки входа (колонка strategy; без strategy — все)."""
    q = f"SELECT {', '.join(LOCK_COLUMNS)} FROM lock_attempts WHERE ts >= ?"
    args: list = [float(since_ts)]
    if until_ts is not None:
        q += " AND ts < ?"
        args.append(float(until_ts))
    if mode:
        q += " AND mode = ?"
        args.append(mode)
    extra, extra_args = _strategy_filter(strategy)
    with _conn() as conn:
        rows = conn.execute(q + extra + " ORDER BY ts", args + extra_args).fetchall()
    return [dict(zip(LOCK_COLUMNS, r)) for r in rows]


def lock_attempts_export(since_ts: float = 0) -> list[tuple]:
    cols = ["COALESCE(strategy, 'lock')" if c == "strategy" else c for c in LOCK_COLUMNS]
    with _conn() as conn:
        return conn.execute(f"SELECT {', '.join(cols)} FROM lock_attempts WHERE ts >= ? ORDER BY ts",
                            (float(since_ts),)).fetchall()


# ----------------------------------------------- его сделки (⛓) ----

FSIG_COLUMNS = ["id", "ts", "trade_ts", "asset", "tf", "start_ts", "side", "token_id", "price", "size", "t_left", "leader",
                "gap_pct", "ask", "action", "trade_id", "confirmed", "his_id"]
FHIS_COLUMNS = ["id", "trade_ts", "seen_ts", "delay_sec", "asset", "tf", "start_ts", "slug", "side", "token_id", "price",
                "size", "tx", "t_left", "signal_id"]
FCHAIN_COLUMNS = ["id", "ts", "block_ts", "block", "tx", "log_index", "exchange", "role", "asset", "tf", "start_ts", "side",
                  "order_side", "token_id", "price", "size", "t_left", "ws_lag", "leader", "ask", "action", "trade_id",
                  "src"]


def _insert(table: str, allowed: list, f: dict, ignore: bool = False) -> int | None:
    bad = set(f) - set(allowed) - {"id"}
    if bad:
        raise ValueError(f"неизвестные поля: {bad}")
    cols = sorted(f)
    verb = "INSERT OR IGNORE" if ignore else "INSERT"
    with _conn() as conn:
        cur = conn.execute(f"{verb} INTO {table} ({', '.join(cols)}) VALUES ({', '.join('?' for _ in cols)})",
                           [f[c] for c in cols])
        return int(cur.lastrowid) if cur.rowcount else None


def _update(table: str, allowed: list, row_id: int, f: dict) -> None:
    bad = set(f) - set(allowed) - {"id"}
    if bad:
        raise ValueError(f"неизвестные поля: {bad}")
    if not f:
        return
    cols = sorted(f)
    with _conn() as conn:
        conn.execute(f"UPDATE {table} SET {', '.join(f'{c} = ?' for c in cols)} WHERE id = ?",
                     [f[c] for c in cols] + [int(row_id)])


def fhis_add(**f) -> int | None:
    """Его сделка из публичной истории; уже была — None."""
    return _insert("follow_his", FHIS_COLUMNS, f, ignore=True)


def fhis_rows(since_ts: float = 0, until_ts: float | None = None) -> list[dict]:
    q = f"SELECT {', '.join(FHIS_COLUMNS)} FROM follow_his WHERE trade_ts >= ?"
    a: list = [float(since_ts)]
    if until_ts is not None:
        q += " AND trade_ts < ?"
        a.append(float(until_ts))
    with _conn() as conn:
        return [dict(zip(FHIS_COLUMNS, r)) for r in conn.execute(q + " ORDER BY trade_ts", a).fetchall()]


def fchain_log(**f) -> int | None:
    """⛓ Его сделка из блокчейна (событие OrderFilled); то же событие второй раз — None."""
    return _insert("follow_chain", FCHAIN_COLUMNS, f, ignore=True)


def fchain_update(row_id: int, **f) -> None:
    _update("follow_chain", FCHAIN_COLUMNS, row_id, f)


def fchain_rows(since_ts: float = 0, until_ts: float | None = None) -> list[dict]:
    q = f"SELECT {', '.join(FCHAIN_COLUMNS)} FROM follow_chain WHERE ts >= ?"
    a: list = [float(since_ts)]
    if until_ts is not None:
        q += " AND ts < ?"
        a.append(float(until_ts))
    with _conn() as conn:
        return [dict(zip(FCHAIN_COLUMNS, r)) for r in conn.execute(q + " ORDER BY ts, id", a).fetchall()]


def fchain_find(tx: str, log_index: int) -> dict | None:
    with _conn() as conn:
        r = conn.execute(f"SELECT {', '.join(FCHAIN_COLUMNS)} FROM follow_chain WHERE tx = ? AND log_index = ?",
                         (str(tx), int(log_index))).fetchone()
    return dict(zip(FCHAIN_COLUMNS, r)) if r else None


def fchain_by_tx(since_ts: float = 0) -> dict[str, list[tuple[str, str]]]:
    """⛓ tx (строчными) → [(action, src)] по его событиям этой транзакции — для сверки с историей."""
    out: dict[str, list[tuple[str, str]]] = {}
    with _conn() as conn:
        for tx, action, src in conn.execute("SELECT tx, action, src FROM follow_chain WHERE ts >= ? AND tx IS NOT NULL",
                                            (float(since_ts),)).fetchall():
            out.setdefault(str(tx).lower(), []).append((str(action or ""), str(src or "")))
    return out


def fhis_by_token(token_id: str) -> dict | None:
    """Последняя его сделка из истории по этому токену (монета, рынок, окно, сторона — для прошлых событий ⛓)."""
    with _conn() as conn:
        r = conn.execute(f"SELECT {', '.join(FHIS_COLUMNS)} FROM follow_his WHERE token_id = ? ORDER BY trade_ts DESC "
                         f"LIMIT 1", (str(token_id),)).fetchone()
    return dict(zip(FHIS_COLUMNS, r)) if r else None


def follow_export(table: str, since_ts: float = 0) -> list[tuple]:
    if table == "follow_chain":
        with _conn() as conn:
            return conn.execute(f"SELECT {', '.join(FCHAIN_COLUMNS)} FROM follow_chain WHERE ts >= ? ORDER BY ts",
                                (float(since_ts),)).fetchall()
    with _conn() as conn:
        return conn.execute(f"SELECT {', '.join(FHIS_COLUMNS)} FROM follow_his WHERE trade_ts >= ? ORDER BY trade_ts",
                            (float(since_ts),)).fetchall()


# ------------------------------------------------- 📡 health.db ----

@contextmanager
def _hconn():
    path = os.path.join(os.path.dirname(settings.DB_PATH) or ".", HEALTH_DB_NAME)
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    conn = sqlite3.connect(path, timeout=30)
    try:
        conn.executescript(_HEALTH_SCHEMA)
        have = {r[1] for r in conn.execute("PRAGMA table_info(health)")}
        for col, typ in HEALTH_LATER_COLUMNS:                 # health.db от v3.3.10/11 — дописать новые колонки
            if col not in have:
                conn.execute(f"ALTER TABLE health ADD COLUMN {col} {typ}")
        yield conn
        conn.commit()
    finally:
        conn.close()


def health_save(rows: list[dict]) -> None:
    if not rows:
        return
    with _hconn() as conn:
        conn.executemany(f"INSERT INTO health ({', '.join(HEALTH_COLUMNS)}) VALUES "
                         f"({', '.join('?' for _ in HEALTH_COLUMNS)})", [[r.get(c) for c in HEALTH_COLUMNS] for r in rows])
        conn.execute("DELETE FROM health WHERE ts < ?", (int(rows[0]["ts"]) - 30 * 86400,))


def health_export(since_ts: float = 0) -> list[tuple]:
    with _hconn() as conn:
        return conn.execute(f"SELECT {', '.join(HEALTH_COLUMNS)} FROM health WHERE ts >= ? ORDER BY ts, lane",
                            (int(since_ts),)).fetchall()

