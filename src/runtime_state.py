"""
Настройки, которые меняются кнопками в Telegram: стартовые значения — из config (переменные окружения), дальше —
в базе (bot_settings) и переживают рестарт, если база на постоянном томе.

Стратегии — по префиксу: safe (🛡 Сейф 5m), imp (⚡ Импульс 5m), lock (🔒 Замок 5m), follow (👣 След), followc (⛓ След по
блокчейну), ethv (🎯 Недооценка ETH), ethc (🏃 Погоня: ETH и с v3.3.8 BTC), ethc2 (🏃 Погоня-2, порог ±0.04%, v3.3.10), ethc3
(🏃 Погоня-3 — по цене Binance прямо сейчас, v3.3.14), ethc4 (🏃 Погоня-4 — по запасу), zap и zap2 (🧮 Запас и 🧮 Запас-2),
dip (🪂 Просадка) — v3.3.15. ↩️ Откат (reb) и 🕓 Фаворит 4h (f4) убраны: их старые настройки в базе просто не читаются.
flip_* — 🛡 Переворот (хедж реальной покупки, исполнившейся намного дешевле сигнала).
У каждой: вкл/выкл (_on), 🔴 реально (_live, иначе только тест), монеты (_coins), ставка: $ (_stake) или % банка (_pct,
режим _mode).
"""
from __future__ import annotations
import builtins

from config import settings
from src import storage

STRATS = ("safe", "imp", "lock", "follow", "followc", "ethv", "ethc", "ethc2", "ethc3", "ethc4", "zap", "zap2", "dip")
MARGIN = ("zap", "zap2", "dip", "ethc4")     # 🧮 / 🧮-2 / 🪂 / 🏃-4 (src/zapas.py): одинаковый набор настроек
PRICE_LIMITS = (0.05, 0.99)
STAKE_LIMITS = (1.0, 1000.0)
PCT_LIMITS = (0.1, 100.0)


def _bool(v) -> bool:
    if isinstance(v, bool):
        return v
    return str(v).strip().lower() in ("1", "true", "yes", "on")


def _coins_csv(v) -> str:
    raw = v if isinstance(v, (list, tuple, builtins.set)) else str(v or "").split(",")
    ok = [a.strip().lower() for a in raw if a and a.strip().lower() in settings.ASSETS]
    return ",".join(sorted(dict.fromkeys(ok), key=lambda a: settings.ASSETS.index(a)))


CHASE_ASSETS = ("eth", "btc")       # 🏃: таблицы «обычной» цены есть для ETH и BTC (v3.3.8); 🧮 и 🪂 — тоже только они


def _chase_coins(v) -> str:
    """🏃: только монеты, для которых есть таблица (ETH, BTC); пусто — ни одной."""
    raw = v if isinstance(v, (list, tuple, builtins.set)) else str(v or "").split(",")
    want = {a.strip().lower() for a in raw if a}
    return ",".join(a for a in CHASE_ASSETS if a in want)


def _eth_only(v) -> str:
    """🎯/🏃: таблицы посчитаны по ETH — другие монеты не принимаем (пусто — стратегия ни по чему не ставит)."""
    raw = v if isinstance(v, (list, tuple, builtins.set)) else str(v or "").split(",")
    return "eth" if any(a and a.strip().lower() == "eth" for a in raw) else ""


def _price(v) -> float:
    return round(min(PRICE_LIMITS[1], max(PRICE_LIMITS[0], float(v))), 3)


def _stake(v) -> float:
    return round(min(STAKE_LIMITS[1], max(STAKE_LIMITS[0], float(v))), 2)


def _pct(v) -> float:
    return round(min(PCT_LIMITS[1], max(PCT_LIMITS[0], float(v))), 2)


def _mode(v) -> str:
    v = str(v).strip().lower()
    if v not in ("usd", "pct"):
        raise ValueError(f"режим ставки: {v}")
    return v


def _nonneg(v) -> float:
    return max(0.0, float(v))


def _sec(lo: int, hi: int):
    return lambda v: int(min(hi, max(lo, int(float(v)))))


def _range(lo: float, hi: float):
    return lambda v: round(min(hi, max(lo, float(v))), 3)


HEDGE_MODES = {"on": ("on", "да", "yes", "1", "true", "вкл", "реально", "real"),
               "test": ("test", "тест", "dry"),
               "off": ("off", "нет", "no", "0", "false", "выкл")}


def _hedge_mode(v) -> str:
    """🛡 хедж 👣: off — нет, test — только в тест-ставках, on — и в реальных."""
    s = str(v).strip().lower()
    for mode, words in HEDGE_MODES.items():
        if s in words:
            return mode
    raise ValueError(f"режим хеджа: {v}")


def parse_zrules(v) -> list[tuple[int, float]]:
    """🛡 «10:3,15:4,20:6,62:12» → [(10, 3.0), (15, 4.0), (20, 6.0), (62, 12.0)]: за ≤N с до конца нужен запас Z≥M
    (по возрастанию секунд; участок N — от предыдущего N до этого). Ни одного годного порога — ValueError."""
    out = {}
    for part in str(v or "").replace(";", ",").split(","):
        if ":" not in part:
            continue
        a, b = part.split(":", 1)
        try:
            sec, z = float(a.strip()), float(b.strip().lstrip("≥>=").strip())
        except ValueError:
            continue
        if 3 <= sec <= 290 and 0 < z <= 100:
            out[int(round(sec))] = round(z, 2)
    if not out:
        raise ValueError("нужны пороги «секунд:Z», например «10:3, 15:4, 20:6, 62:12»")
    return sorted(out.items())


def _zrules_csv(v) -> str:
    return ",".join(f"{sec}:{z:g}" for sec, z in parse_zrules(v))


def addr_csv(v) -> str:
    """Адреса контрактов «0x…,0x…» → строчными, без повторов и мусора (⛓: найденные сверкой биржи)."""
    raw = v if isinstance(v, (list, tuple, builtins.set)) else str(v or "").replace(";", ",").split(",")
    ok = []
    for a in raw:
        a = str(a or "").strip().lower()
        if a.startswith("0x") and len(a) == 42 and all(c in "0123456789abcdef" for c in a[2:]) and a not in ok:
            ok.append(a)
    return ",".join(ok)


def _strat_defaults(p: str, on: bool, live: bool, coins: str, usd: float, pct: float, coins_fn=_coins_csv) -> dict:
    return {f"{p}_on": on, f"{p}_live": live, f"{p}_coins": coins_fn(coins), f"{p}_stake": _stake(usd),
            f"{p}_mode": "pct" if pct > 0 else "usd", f"{p}_pct": _pct(pct if pct > 0 else 1.0)}


def _margin_defaults(p: str, on: bool, live: bool, z: float, pre: str) -> dict:
    """🧮 / 🧮-2 / 🪂 / 🏃-4: участок, цена, запас, стоп — из настроек {pre}_*."""
    g = lambda k: getattr(settings, f"{pre}_{k}")  # noqa: E731
    return {**_strat_defaults(p, on, live, g("COINS"), g("STAKE_USDC"), g("STAKE_PCT"), coins_fn=_chase_coins),
            f"{p}_from": _sec(6, 290)(max(g("FROM_SEC"), g("TO_SEC"))), f"{p}_to": _sec(3, 289)(min(g("FROM_SEC"), g("TO_SEC"))),
            f"{p}_pmin": _price(min(g("MIN_PRICE"), g("MAX_PRICE"))), f"{p}_pmax": _price(max(g("MIN_PRICE"), g("MAX_PRICE"))),
            f"{p}_z": _range(0.3, 10)(z), f"{p}_stop": bool(g("STOP")), f"{p}_stop_z": _range(-5, 2)(g("STOP_Z"))}


_DEFAULTS = {
    "dry_run": settings.DRY_RUN,
    "stop": max(0.0, settings.STOP_USDC),
    "bank_manual": max(0.0, settings.BANK_USDC),
    **_strat_defaults("safe", settings.SAFE_ON, settings.SAFE_LIVE, settings.SAFE_COINS, settings.SAFE_STAKE_USDC,
                      settings.SAFE_STAKE_PCT),
    "safe_long": _coins_csv(settings.SAFE_LONG_COINS),
    "safe_rules": _zrules_csv(settings.SAFE_RULES),
    "safe_to": _sec(2, 30)(settings.SAFE_TO_SEC),
    "safe_pmin": _price(min(settings.SAFE_MIN_PRICE, settings.SAFE_MAX_PRICE)),
    "safe_pmax": _price(max(settings.SAFE_MIN_PRICE, settings.SAFE_MAX_PRICE)),
    "safe_fast": bool(settings.SAFE_FAST),
    "safe_tries": _sec(1, 10)(settings.SAFE_MAX_ORDERS),
    **_strat_defaults("imp", settings.IMP_ON, settings.IMP_LIVE, settings.IMP_COINS, settings.IMP_STAKE_USDC,
                      settings.IMP_STAKE_PCT),
    "imp_from": _sec(10, 295)(max(settings.IMP_FROM_SEC, settings.IMP_TO_SEC)),
    "imp_to": _sec(5, 290)(min(settings.IMP_FROM_SEC, settings.IMP_TO_SEC)),
    "imp_pmin": _price(min(settings.IMP_MIN_PRICE, settings.IMP_MAX_PRICE)),
    "imp_pmax": _price(max(settings.IMP_MIN_PRICE, settings.IMP_MAX_PRICE)),
    "imp_live_pmax": _price(settings.IMP_LIVE_MAX_PRICE),       # ⚡: потолок цены реальных ставок (тест — до imp_pmax)
    "imp_atr": _nonneg(settings.IMP_MIN_ATR),
    "imp_mom": _nonneg(settings.IMP_MOM_PCT),
    "imp_chase": bool(settings.IMP_CHASE),     # ⚡ 🏃 Догон (v3.3.6): реальный ордер сразу с потолком «💰 Реал до»
    **_strat_defaults("lock", settings.LOCK_ON, settings.LOCK_LIVE, settings.LOCK_COINS, settings.LOCK_STAKE_USDC,
                      settings.LOCK_STAKE_PCT),
    "lock_from": _sec(3, 60)(max(settings.LOCK_FROM_SEC, settings.LOCK_TO_SEC)),
    "lock_to": _sec(2, 59)(min(settings.LOCK_FROM_SEC, settings.LOCK_TO_SEC)),
    "lock_pmin": _price(min(settings.LOCK_MIN_PRICE, settings.LOCK_MAX_PRICE)),
    "lock_pmax": _price(max(settings.LOCK_MIN_PRICE, settings.LOCK_MAX_PRICE)),
    "lock_gap": _nonneg(settings.LOCK_MIN_GAP_PCT),
    "lock_tries": _sec(1, 5)(settings.LOCK_MAX_TRIES),
    **_strat_defaults("follow", settings.FOLLOW_ON, settings.FOLLOW_LIVE, settings.FOLLOW_COINS,
                      settings.FOLLOW_STAKE_USDC, settings.FOLLOW_STAKE_PCT),
    "follow_from": _sec(3, 300)(max(settings.FOLLOW_FROM_SEC, settings.FOLLOW_TO_SEC)),
    "follow_to": _sec(1, 299)(min(settings.FOLLOW_FROM_SEC, settings.FOLLOW_TO_SEC)),
    "follow_pmin": _price(min(settings.FOLLOW_MIN_PRICE, settings.FOLLOW_MAX_PRICE)),
    "follow_pmax": _price(max(settings.FOLLOW_MIN_PRICE, settings.FOLLOW_MAX_PRICE)),
    "follow_sizes": str(settings.FOLLOW_SIZES),
    "follow_auto": bool(settings.FOLLOW_AUTO),
    "follow_learned": "",
    "follow_lead": bool(settings.FOLLOW_NEED_LEADER),
    "follow_tf": str(settings.FOLLOW_TF),
    "follow_split": bool(settings.FOLLOW_SPLIT),
    "follow_split_from": _sec(0, 300)(settings.FOLLOW_SPLIT_FROM_SEC),
    "follow_split_first": _range(5, 95)(settings.FOLLOW_SPLIT_FIRST_PCT),
    "follow_split_wait": _range(1, 30)(settings.FOLLOW_SPLIT_WAIT_SEC),
    "follow_skip_from": _sec(0, 300)(max(settings.FOLLOW_SKIP_FROM_SEC, settings.FOLLOW_SKIP_TO_SEC)),
    "follow_skip_to": _sec(0, 300)(min(settings.FOLLOW_SKIP_FROM_SEC, settings.FOLLOW_SKIP_TO_SEC)),
    "follow_hedge": _hedge_mode(settings.FOLLOW_HEDGE),
    "follow_hedge_z": _range(0.1, 3)(settings.FOLLOW_HEDGE_Z),
    "follow_hedge_max": _range(0.01, 0.5)(settings.FOLLOW_HEDGE_MAX_PRICE),
    **_strat_defaults("followc", settings.FOLLOWC_ON, settings.FOLLOWC_LIVE, settings.FOLLOWC_COINS,
                      settings.FOLLOWC_STAKE_USDC, settings.FOLLOWC_STAKE_PCT),
    "followc_from": _sec(3, 300)(max(settings.FOLLOWC_FROM_SEC, settings.FOLLOWC_TO_SEC)),
    "followc_to": _sec(1, 299)(min(settings.FOLLOWC_FROM_SEC, settings.FOLLOWC_TO_SEC)),
    "followc_pmin": _price(min(settings.FOLLOWC_MIN_PRICE, settings.FOLLOWC_MAX_PRICE)),
    "followc_pmax": _price(max(settings.FOLLOWC_MIN_PRICE, settings.FOLLOWC_MAX_PRICE)),
    "followc_lead": bool(settings.FOLLOWC_NEED_LEADER),
    "followc_skip": bool(settings.FOLLOWC_SKIP),       # ⏭ пропуск 20–35 с у ⛓ (у 👣 — свой, follow_skip_*)
    "chain_found": "",                 # ⛓: контракты биржи, которые нашла сверка с историей (не из CHAIN_EXCHANGES)
    "flip_on": bool(settings.FLIP_ON),
    "flip_gap": _range(0.01, 0.5)(settings.FLIP_GAP),
    "flip_pair": _range(1.0, 1.9)(settings.FLIP_MAX_PAIR),
    **_strat_defaults("ethv", settings.ETHV_ON, settings.ETHV_LIVE, "eth", settings.ETHV_STAKE_USDC,
                      settings.ETHV_STAKE_PCT),
    "ethv_from": _sec(7, 60)(max(settings.ETHV_FROM_SEC, settings.ETHV_TO_SEC)),
    "ethv_to": _sec(6, 59)(min(settings.ETHV_FROM_SEC, settings.ETHV_TO_SEC)),
    "ethv_pmin": _price(min(settings.ETHV_MIN_PRICE, settings.ETHV_MAX_PRICE)),
    "ethv_pmax": _price(max(settings.ETHV_MIN_PRICE, settings.ETHV_MAX_PRICE)),
    "ethv_edge": _range(0.01, 0.5)(settings.ETHV_EDGE),
    **_strat_defaults("ethc", settings.ETHC_ON, settings.ETHC_LIVE, settings.ETHC_COINS, settings.ETHC_STAKE_USDC,
                      settings.ETHC_STAKE_PCT, coins_fn=_chase_coins),
    "ethc_live_coins": _chase_coins(settings.ETHC_LIVE_COINS),   # 🏃: по каким монетам реальные (остальные — тест)
    # 🏃 Погоня-2 (v3.3.10): те же настройки, свои значения; по умолчанию — как у 🏃, только порог ±0.04%
    **_strat_defaults("ethc2", settings.ETHC2_ON, settings.ETHC2_LIVE, settings.ETHC2_COINS, settings.ETHC2_STAKE_USDC,
                      settings.ETHC2_STAKE_PCT, coins_fn=_chase_coins),
    "ethc2_from": _sec(31, 120)(max(settings.ETHC_FROM_SEC, settings.ETHC_TO_SEC)),
    "ethc2_to": _sec(30, 119)(min(settings.ETHC_FROM_SEC, settings.ETHC_TO_SEC)),
    "ethc2_pmax": _price(settings.ETHC_MAX_PRICE), "ethc2_cross": _range(0.01, 0.4)(settings.ETHC2_CROSS_PCT),
    "ethc2_lag": _range(0.02, 0.5)(settings.ETHC_LAG), "ethc2_chase": bool(settings.ETHC_CHASE),
    "ethc2_live_coins": _chase_coins(settings.ETHC2_LIVE_COINS),
    # 🏃 Погоня-3 (v3.3.14): по цене Binance прямо сейчас; участок у BTC (ethc3_*) и ETH (ethc3_eth_*) свой
    **_strat_defaults("ethc3", settings.ETHC3_ON, settings.ETHC3_LIVE, settings.ETHC3_COINS, settings.ETHC3_STAKE_USDC,
                      settings.ETHC3_STAKE_PCT, coins_fn=_chase_coins),
    "ethc3_from": _sec(31, 120)(max(settings.ETHC3_FROM_SEC, settings.ETHC3_TO_SEC)),
    "ethc3_to": _sec(30, 119)(min(settings.ETHC3_FROM_SEC, settings.ETHC3_TO_SEC)),
    "ethc3_eth_from": _sec(31, 120)(max(settings.ETHC3_ETH_FROM_SEC, settings.ETHC3_ETH_TO_SEC)),
    "ethc3_eth_to": _sec(30, 119)(min(settings.ETHC3_ETH_FROM_SEC, settings.ETHC3_ETH_TO_SEC)),
    "ethc3_pmax": _price(settings.ETHC3_MAX_PRICE), "ethc3_cross": _range(0.01, 0.4)(settings.ETHC3_CROSS_PCT),
    "ethc3_lag": _range(0.02, 0.5)(settings.ETHC3_LAG), "ethc3_chase": bool(settings.ETHC_CHASE),
    "ethc3_live_coins": _chase_coins(settings.ETHC3_LIVE_COINS),
    "ethc_from": _sec(31, 120)(max(settings.ETHC_FROM_SEC, settings.ETHC_TO_SEC)),
    "ethc_to": _sec(30, 119)(min(settings.ETHC_FROM_SEC, settings.ETHC_TO_SEC)),
    "ethc_pmax": _price(settings.ETHC_MAX_PRICE),
    "ethc_cross": _range(0.01, 0.4)(settings.ETHC_CROSS_PCT),
    "ethc_lag": _range(0.02, 0.5)(settings.ETHC_LAG),
    "ethc_chase": bool(settings.ETHC_CHASE),   # 🏃 Догон (v3.3.7): реальный ордер сразу с потолком «💲 Цена до»
    # 🧮 Запас, 🧮 Запас-2 и 🪂 Просадка (v3.3.15)
    **_margin_defaults("zap", settings.ZAP_ON, settings.ZAP_LIVE, settings.ZAP_Z, "ZAP"),
    **_margin_defaults("zap2", settings.ZAP2_ON, settings.ZAP2_LIVE, settings.ZAP2_Z, "ZAP"),
    **_margin_defaults("dip", settings.DIP_ON, settings.DIP_LIVE, settings.DIP_Z, "DIP"),
    **_margin_defaults("ethc4", settings.ETHC4_ON, settings.ETHC4_LIVE, settings.DIP_Z, "DIP"),
    "ethc4_coins": _chase_coins(settings.ETHC4_COINS), "ethc4_live_coins": _chase_coins(settings.ETHC4_LIVE_COINS),
    "ethc4_from": _sec(6, 290)(max(settings.ETHC4_FROM_SEC, settings.ETHC4_TO_SEC)),
    "ethc4_to": _sec(3, 289)(min(settings.ETHC4_FROM_SEC, settings.ETHC4_TO_SEC)),
    "zap_add_pct": _range(0, 200)(settings.ZAP_ADD_PCT), "zap_add_sec": _sec(5, 60)(settings.ZAP_ADD_SEC),
    "zap_add_z": _range(0.5, 10)(settings.ZAP_ADD_Z),
    "dip_live_coins": _chase_coins(settings.DIP_LIVE_COINS),
    "last_report_day": 0,
}

_CASTERS = {
    "dry_run": _bool, "stop": _nonneg, "bank_manual": _nonneg, "last_report_day": lambda v: int(float(v)),
    "safe_long": _coins_csv, "safe_rules": _zrules_csv, "safe_to": _sec(2, 30), "safe_pmin": _price,
    "safe_pmax": _price, "safe_fast": _bool, "safe_tries": _sec(1, 10),
    "imp_from": _sec(10, 295), "imp_to": _sec(5, 290), "imp_pmin": _price, "imp_pmax": _price, "imp_live_pmax": _price,
    "imp_atr": _nonneg, "imp_mom": _nonneg, "imp_chase": _bool,
    "lock_from": _sec(3, 60), "lock_to": _sec(2, 59), "lock_pmin": _price, "lock_pmax": _price, "lock_gap": _nonneg,
    "lock_tries": _sec(1, 5),
    "follow_from": _sec(3, 300), "follow_to": _sec(1, 299), "follow_pmin": _price, "follow_pmax": _price,
    "follow_sizes": str, "follow_lead": _bool, "follow_tf": str, "follow_auto": _bool, "follow_learned": str,
    "follow_split": _bool, "follow_split_from": _sec(0, 300), "follow_split_first": _range(5, 95),
    "follow_split_wait": _range(1, 30), "follow_hedge": _hedge_mode, "follow_hedge_z": _range(0.1, 3),
    "follow_hedge_max": _range(0.01, 0.5), "follow_skip_from": _sec(0, 300), "follow_skip_to": _sec(0, 300),
    "followc_from": _sec(3, 300), "followc_to": _sec(1, 299), "followc_pmin": _price, "followc_pmax": _price,
    "followc_lead": _bool, "followc_skip": _bool, "chain_found": addr_csv, "flip_on": _bool, "flip_gap": _range(0.01, 0.5),
    "flip_pair": _range(1.0, 1.9),
    "ethv_from": _sec(7, 60), "ethv_to": _sec(6, 59), "ethv_pmin": _price, "ethv_pmax": _price,
    "ethv_edge": _range(0.01, 0.5),
    "ethc_from": _sec(31, 120), "ethc_to": _sec(30, 119), "ethc_pmax": _price, "ethc_cross": _range(0.01, 0.4),
    "ethc_lag": _range(0.02, 0.5), "ethc_chase": _bool, "ethc_live_coins": _chase_coins,
    "ethc2_from": _sec(31, 120), "ethc2_to": _sec(30, 119), "ethc2_pmax": _price, "ethc2_cross": _range(0.01, 0.4),
    "ethc2_lag": _range(0.02, 0.5), "ethc2_chase": _bool, "ethc2_live_coins": _chase_coins,
    "ethc3_from": _sec(31, 120), "ethc3_to": _sec(30, 119), "ethc3_eth_from": _sec(31, 120),
    "ethc3_eth_to": _sec(30, 119), "ethc3_pmax": _price, "ethc3_cross": _range(0.01, 0.4),
    "ethc3_lag": _range(0.02, 0.5), "ethc3_chase": _bool, "ethc3_live_coins": _chase_coins,
    "zap_add_pct": _range(0, 200), "zap_add_sec": _sec(5, 60), "zap_add_z": _range(0.5, 10), "dip_live_coins": _chase_coins,
    "ethc4_live_coins": _chase_coins,
}
for _p in STRATS:
    _CASTERS.update({f"{_p}_on": _bool, f"{_p}_live": _bool, f"{_p}_stake": _stake, f"{_p}_mode": _mode,
                     f"{_p}_pct": _pct, f"{_p}_coins": (_eth_only if _p == "ethv" else _chase_coins
                                                         if _p.startswith("ethc") or _p in MARGIN else _coins_csv)})
for _p in MARGIN:
    _CASTERS.update({f"{_p}_from": _sec(6, 290), f"{_p}_to": _sec(3, 289), f"{_p}_pmin": _price, f"{_p}_pmax": _price,
                     f"{_p}_z": _range(0.3, 10), f"{_p}_stop": _bool, f"{_p}_stop_z": _range(-5, 2)})

_state: dict = dict(_DEFAULTS)


MIGRATIONS = ("migr_safe_price_1213", "migr_follow_auto_1215", "migr_ethc_btc_1217", "migr_ethc2_1218",
              "migr_ethc3_1222", "migr_zap_1224")
OLD_FOLLOW_SIZES = (50.0, 75.0)          # размеры старого списка по умолчанию — он так не ставит (разбор 15.12)


def init_from_db() -> None:
    """Вызывать один раз при старте, после storage.init_db(). Битые значения в базе пропускаем."""
    stored = storage.get_all_settings()
    for key, raw in stored.items():
        if key in _CASTERS:
            try:
                _state[key] = _CASTERS[key](raw)
            except (TypeError, ValueError):
                pass
    _migrate(stored)


def _same(raw, value: float) -> bool:
    try:
        return abs(float(raw) - value) < 1e-9
    except (TypeError, ValueError):
        return False


def _migrate(stored: dict) -> None:
    """Разовые правки сохранённых настроек (каждая — один раз, отметка в базе)."""
    if "migr_safe_price_1213" not in stored:
        # 🛡: старое «по умолчанию» 0.95–0.99 → 0.96–0.98 (входы ровно по 0.95 и 0.99 на архиве проигрывали; см. config)
        if _same(stored.get("safe_pmin"), 0.95) and _same(stored.get("safe_pmax"), 0.99):
            set("safe_pmin", 0.96)
            set("safe_pmax", 0.98)
        storage.set_setting("migr_safe_price_1213", 1)
    if "migr_follow_auto_1215" not in stored:
        # 👣: размеры почерка снова «авто» (по его последним сделкам). Разбор 15.12: бот ставил по чужим сделкам на 50
        # акций / $50 из списка «50,75,80,120» — авто его размеры 80/81/120 и не включило бы. Список без 50/75.
        set("follow_auto", True)
        old = _nums(stored.get("follow_sizes"))
        sizes = [v for v in old if v not in OLD_FOLLOW_SIZES]
        if not sizes or set_(old) <= {50.0, 75.0, 80.0, 120.0}:      # старый список по умолчанию — новый по умолчанию
            set("follow_sizes", settings.FOLLOW_SIZES)
        else:                                                        # свой список — только без 50/75
            set("follow_sizes", ",".join(f"{v:g}" for v in sizes))
        storage.set_setting("migr_follow_auto_1215", 1)
    if "migr_ethc_btc_1217" not in stored:
        # 🏃 (v3.3.8): добавить BTC в тест — правило проверено на архиве BTC; реальные по BTC — только если добавить
        # её в «💰 Реал» (ethc_live_coins), по умолчанию там одна ETH
        if "ethc_coins" in stored and "btc" not in coins("ethc"):
            set("ethc_coins", coins("ethc") + ["btc"])
        storage.set_setting("migr_ethc_btc_1217", 1)
    if "migr_ethc2_1218" not in stored:
        # 🏃 второй порог v3.3.9 (ethc_cross2, только тест, остальное — как у 🏃) → отдельная стратегия 🏃 Погоня-2
        # (ethc2). Берёт порог и текущие настройки 🏃 (окно, цена, отставание, догон, ставка) — тест идёт дальше так же;
        # «нет» (0) — выключена. Реал у 🏃-2 выключен, пока не включишь.
        for k in ("from", "to", "pmax", "lag", "chase", "stake", "mode", "pct"):
            if f"ethc_{k}" in stored:
                _try_set(f"ethc2_{k}", get(f"ethc_{k}"))
        if "ethc_cross2" in stored:
            try:
                v = float(stored["ethc_cross2"] or 0)
            except (TypeError, ValueError):
                v = float(settings.ETHC2_CROSS_PCT)
            if v > 0:
                _try_set("ethc2_cross", v)
            else:
                set("ethc2_on", False)
        storage.set_setting("migr_ethc2_1218", 1)
    if "migr_ethc3_1222" not in stored:
        # 🏃 Погоня-3 (v3.3.14): ставка — как сейчас у 🏃-2, чтобы итоги в $ можно было сравнивать. Реал выключен.
        for k in ("stake", "mode", "pct"):
            if f"ethc2_{k}" in stored:
                _try_set(f"ethc3_{k}", get(f"ethc2_{k}"))
        storage.set_setting("migr_ethc3_1222", 1)
    if "migr_zap_1224" not in stored:
        # 🧮 и 🪂 (v3.3.15): ставки — как у похожих по риску: 🧮 и 🧮-2 (0.95–0.99) — как у ⛓, 🪂 и 🏃-4 — как у 🏃-2. Реал
        # выключен.
        for new, old in (("zap", "followc"), ("zap2", "followc"), ("dip", "ethc2"), ("ethc4", "ethc2")):
            for k in ("stake", "mode", "pct"):
                if f"{old}_{k}" in stored:
                    _try_set(f"{new}_{k}", get(f"{old}_{k}"))
        storage.set_setting("migr_zap_1224", 1)


def _try_set(key: str, value) -> None:
    try:
        set(key, value)
    except (TypeError, ValueError):
        pass


set_ = builtins.set          # в модуле есть своя функция set(key, value)


def _nums(raw) -> list[float]:
    out = []
    for part in str(raw or "").replace(";", ",").split(","):
        try:
            v = float(part.strip())
        except ValueError:
            continue
        if v > 0:
            out.append(v)
    return out


def get(key: str):
    return _state.get(key)


def set(key: str, value) -> None:
    if key in _CASTERS:
        value = _CASTERS[key](value)
    _state[key] = value
    storage.set_setting(key, value)


def coins(p: str) -> list[str]:
    return [a for a in str(_state.get(f"{p}_coins") or "").split(",") if a]


def toggle_coin(p: str, asset: str) -> bool:
    """Включить/выключить монету у стратегии. Возвращает: включена ли теперь."""
    cur = coins(p)
    on = asset not in cur
    new = cur + [asset] if on else [a for a in cur if a != asset]
    set(f"{p}_coins", new)
    return asset in coins(p)


def zrules() -> list[tuple[int, float]]:
    return parse_zrules(_state.get("safe_rules"))


def long_coins() -> list[str]:
    """🛡: монеты, которым можно входить раньше, чем за SAFE_SHORT_SEC с до конца."""
    return [a for a in str(_state.get("safe_long") or "").split(",") if a]
