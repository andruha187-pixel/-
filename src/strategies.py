"""
Стратегии бота (каждая: вкл/выкл, 🧪 тест / 🔴 реально, свои монеты и ставка):

⚡ Импульс 5m (imp) — как кошелёк pestimator. С IMP_FROM_SEC до IMP_TO_SEC секунд до конца окна: цена Chainlink ушла
   от страйка на ≥ IMP_MIN_ATR ATR и за последние IMP_MOM_SEC секунд прошла ещё ≥ IMP_MOM_PCT % в ту же сторону, а
   ведущая сторона в стакане ещё дешёвая (IMP_MIN_PRICE–IMP_MAX_PRICE) — покупаем её. Архив 20.10–09.12 (7 монет):
   рынок недооценивает такой ход только пока цена ≤0.72 (выше — цена честная).
   v3.3.6 — покупать быстрее: проверка на участке входа каждые IMP_POLL_MS мс и по каждому изменению стакана (было — раз в
   секунду); 🏃 Догон (imp_chase) — реальный ордер сразу с потолком «💰 Реал до», а не ask сигнала + 1¢; ордера
   подписаны заранее (как у 🔒), соединение с биржей тёплое; каждый реальный ордер и каждый тест-сигнал — строка в
   lock_attempts (strategy = imp: стакан перед ордером, ответ биржи, ask через 0.5 и 1 с).
🎯 Недооценка ETH 5m (ethv, только тест) — за ethv_from–ethv_to с до конца лидер ETH по формуле Polymarket стоит
   ethv_pmin–ethv_pmax, а по архиву при таком запасе Z и времени до конца он выигрывает чаще (таблица src/eth_tables.py)
   на ≥ ethv_edge — покупаем лидера. Архив, вне выборки: ~15 ставок в день, выигрыш 86% при цене 0.83, +3.2%.
🏃 Погоня 5m (ethc; идея открытого бота doge-8) — за ethc_from–ethc_to с до конца прогноз итоговой
   средней (ETH, с v3.3.8 и BTC — своя таблица «обычной» цены) пересёк ±ethc_cross % от страйка, а цена этой стороны ≤ ethc_pmax и ниже её «обычной» цены при таком
   отрыве (медиана по архиву) на ≥ ethc_lag — покупаем. Архив, вне выборки: ~2 ставки в день, 60% при цене 0.56.
   v3.3.10 — 🏃 Погоня-2 (ethc2): то же правило со своими настройками (по умолчанию порог ±0.04%), свой тест/реал,
   своя «одна ставка на окно» — с 🏃 друг другу не мешают (в одном окне могут войти обе). Заменила «второй порог» v3.3.9.
   v3.3.7 — быстрый вход, как у ⚡: проверка каждые ETHC_POLL_MS мс и по каждому изменению стакана (пересечение — против
   отрыва ~1 с назад), 🏃 Догон до «💲 Цена до», готовые ордера, журнал попыток (lock_attempts, strategy = ethc).
   v3.3.14 — 🏃 Погоня-3 (ethc3, тест): то же правило, но цена — спот Binance прямо сейчас (src/fastfeed.py), а не с той
   задержкой ~2 с, с которой приходил Chainlink. Свои настройки, участок входа у BTC и ETH свой, своя «одна ставка на
   окно», своя история отрыва. Тест честный: покупка — по стакану через ETHC3_TEST_DELAY_MS после сигнала (столько идёт
   реальный ордер), с теми же повторами, что у реального; цена ушла — «не успел» (_enter_sim).
↩️ Откат и 🕓 Фаворит 4h убраны 12.12 (META оставлены — старые ставки в истории и файлах подписаны).
🔒 Замок 5m (lock) — как кошелёк hanbaoji888. Polymarket решает окно 5m по средней цене Chainlink за последние 60 с
   против средней за 60 с до старта. За lock_from–lock_to секунд до конца большая часть этой средней уже набрана: бот
   считает прогноз итога и покупает лидера, если его ask lock_pmin–lock_pmax. Хорошие цены здесь исчезают за 1–2 с,
   поэтому проверка — по каждому изменению стакана (и не реже LOCK_POLL_MS мс), реальные ордера подписаны заранее
   (src/presign.py), соединение с биржей «разогрето» за LOCK_WARM_SEC с до участка: в момент сигнала — только отправка.
   Каждая попытка пишется в lock_attempts (задержка ответа биржи, исполнилось ли, держалась ли цена).
🛡 Сейф 5m (safe) — «сделки, которые не проигрывают» (разбор 12.12). Тот же прогноз итога, что у 🔒, плюс запас
   Z = |прогноз итоговой средней − страйк| ÷ разброс итоговой средней на оставшееся время (σ — 2-секундные приращения
   Chainlink за последние 60 с, ровно как в архиве, на котором подбирали пороги). Порог растёт с временем до конца:
   за 6–10 с Z≥3, 10–15 с — 4, 15–20 с — 6, 20–62 с — 12 (safe_rules); дальше 15 с — только монеты safe_long (BTC).
   По BTC ещё и быстрые цены бирж должны давать запас не ниже порога. Ask лидера 0.96–0.98 (13.12: ровно по 0.95 и 0.99
   на архиве были проигрыши). Архив 20.10–12.12, чистые цены: BTC 153 ставки, ETH за 6–15 с 44 — ни одного проигрыша,
   +2.7% на ставку. Тот же быстрый цикл, что у 🔒 (по каждому
   изменению стакана), ордера подписаны заранее; не исполнилось — бот ждёт, пока условие снова выполнится, до
   safe_tries ордеров за окно. Попытки — в lock_attempts (strategy = safe, z, z_fast).
⛓ След-блокчейн (followc, v3.3) — те же входы hanbaoji888, что у 👣, но его сделки бот видит в блокчейне Polygon
   (src/chain_follow.py), а не угадывает по «почерку». Ставки окон 15m — followc15. v3.3.1 — контракт крипто-рынков
   0xe333…, проверка при подключении и сверка с историей; v3.3.2 — ⚡ опрос узла в зоне ставок (подписка глохла).
🧮 Запас, 🧮 Запас-2, 🪂 Просадка и 🏃 Погоня-4 (zap, zap2, dip, ethc4; v3.3.15, src/zapas.py) — по запасу: отрыв прогноза
   итога от страйка в «сигмах» обычного хода цены (src/volfeed.py: секундные цены Binance за 1 мин, 5 мин и час). 🧮 —
   последние 45 с, запас большой, лидер 0.95–0.99; 🪂 — последняя минута, запас ещё есть, а лидер подешевел до 0.40–0.80;
   🏃-4 — то же, что 🪂, но весь остаток окна до последней минуты, только BTC: Polymarket не догнал Binance.
   ➕ докупка, пока цена держится (zaph), 🛑 стоп по запасу.
🛡 Переворот (v3.3, src/flip_guard.py) — у реальных 🔒/🛡/👣/⛓: исполнилось на ≥ flip_gap дешевле ask сигнала — сразу
   другая сторона на столько же акций, если пара ≤ flip_pair.

Тестовая ставка — по живому стакану (сколько можно купить не дороже потолка), с комиссией тейкера. Реальная — FAK не
дороже потолка, если стратегия 🔴, бот в LIVE и дневной стоп не сработал; не исполнилось — снова, пока условие
держится. Одна ставка на окно у каждой стратегии. Итог — по официальному исходу рынка.
"""
from __future__ import annotations
import asyncio
import logging
import math
import time
from collections import Counter, defaultdict

from config import settings
from src import (atr_feed, book_stream, chainlink_feed, exch_feed, market_discovery, presign, runtime_state, storage,
                 windows)

log = logging.getLogger("strategies")

META = {
    "imp": {"name": "⚡ Импульс 5m", "short": "⚡ Импульс", "tf": "5m"},
    "reb": {"name": "↩️ Откат 5m", "short": "↩️ Откат", "tf": "5m"},
    "f4": {"name": "🕓 Фаворит 4h", "short": "🕓 Фаворит 4h", "tf": "4h"},
    "lock": {"name": "🔒 Замок 5m", "short": "🔒 Замок", "tf": "5m"},
    "follow": {"name": "👣 След 5m/15m", "short": "👣 След", "tf": "5m"},
    "follow15": {"name": "👣 След 15m", "short": "👣 След 15m", "tf": "15m"},   # ставки 👣 по окнам 15m
    "followc": {"name": "⛓ След-блокчейн", "short": "⛓ След-чейн", "tf": "5m"},  # тот же кошелёк, но по блокчейну
    "followc15": {"name": "⛓ След-блокчейн 15m", "short": "⛓ След-чейн 15m", "tf": "15m"},
    "safe": {"name": "🛡 Сейф 5m", "short": "🛡 Сейф", "tf": "5m"},
    "ethv": {"name": "🎯 Недооценка ETH 5m", "short": "🎯 Недооценка ETH", "tf": "5m"},
    "ethc": {"name": "🏃 Погоня 5m", "short": "🏃 Погоня", "tf": "5m"},      # v3.3.8: ETH и BTC
    "ethc2": {"name": "🏃 Погоня-2 5m", "short": "🏃 Погоня-2", "tf": "5m"},  # v3.3.10: то же, порог ±0.04%
    "ethc3": {"name": "🏃 Погоня-3 5m (быстрая)", "short": "🏃 Погоня-3", "tf": "5m"},  # v3.3.14: цена Binance «сейчас»
    "zap": {"name": "🧮 Запас 5m", "short": "🧮 Запас", "tf": "5m"},          # v3.3.15 (src/zapas.py)
    "zap2": {"name": "🧮 Запас-2 5m (от 2.0)", "short": "🧮 Запас-2", "tf": "5m"},
    "zaph": {"name": "➕ Запас: докупка", "short": "➕ Докупка", "tf": "5m"},  # ставки ➕ — в счёт 🧮
    "dip": {"name": "🪂 Просадка 5m", "short": "🪂 Просадка", "tf": "5m"},
    "ethc4": {"name": "🏃 Погоня-4 5m (по запасу)", "short": "🏃 Погоня-4", "tf": "5m"},
}
ORDER = ("safe", "imp", "lock", "follow", "followc", "ethv", "ethc", "ethc2", "ethc3", "ethc4", "zap", "zap2", "dip")
CHASE = ("ethc", "ethc2", "ethc3")   # 🏃 — одно правило, у каждой свои настройки, друг другу не мешают
QUICK = ("ethc3",)                   # 🏃 по спотовой цене Binance прямо сейчас; тест — с задержкой реального ордера
MARGIN = ("zap", "zap2", "zaph", "dip", "ethc4")   # 🧮 / ➕ / 🪂 / 🏃-4 (src/zapas.py): реальный ордер сразу с потолком цены, тест — с задержкой
MARGIN_POLL_SEC = 0.1                # …и ждут цену до конца участка: как часто проверять условие, пока не купили
MIN_ORDER_SHARES = 5.0        # меньше 5 акций биржа ордер не берёт
MIN_TRADE_USDC = 1.0          # тестовая покупка меньше — «мало объёма», пробуем дальше
PRICE_SLIP = 0.01             # потолок — ask + 1¢, но не выше верхней границы цены стратегии
BOOK_MAX_AGE_MS = 30_000      # стакан без обновлений дольше — не входим
LIVE_RETRY_SEC = 0.5
LIVE_MAX_TRIES = 20
LIVE_MAX_ERRORS = 3
SETTLE_LAG_SEC = 90
SETTLE_MAX_AGE_SEC = 3 * 86400
ERROR_NOTE_EVERY_SEC = 3600
BANK_REFRESH_SEC = 300
LOCK_RETRY_SEC = 0.25          # 🔒: пауза между попытками в окне
LOCK_CHECK_AFTER = (0.5, 1.0)  # 🔒 тест: через сколько секунд после сигнала смотрим, держится ли ask
_MONEY_MARKERS = ("balance", "allowance", "insufficient funds")

_done: dict[tuple, bool] = {}                  # (стратегия, монета, старт) -> ставка сделана / окно прошло
_why_last: dict[tuple, str] = {}               # последняя причина «не входим» по окну
_why: dict[str, Counter] = defaultdict(Counter)  # стратегия -> {причина: окон}
_live_note: dict[str, dict] = defaultdict(lambda: {"why": "", "ts": 0.0})
_err_notes: dict[str, float] = {}
_bank = {"wallet": None, "ts": 0.0, "error": ""}
_tasks: set = set()
_stop_day = {"day": None}
_k_cache: dict[tuple, float] = {}              # 🔒 (монета, старт) -> страйк по формуле (средняя 60 с до старта)
_presign_started: set = set()                  # 🔒 (монета, старт) — подпись для окна уже запускали
_live_ok: dict[tuple, bool] = {}               # 🔒/🛡 (стратегия, монета, старт) -> реальная разрешена (заранее)
_warm_started: set = set()                     # 🔒 старты окон — соединение с биржей перед участком уже грели
_ping_ms: list = []                            # 🔒/🛡 время ответа биржи на запрос-разогрев (последние 50)
_zone_tokens: set = set()                      # 🔒/🛡 токены окон на участке входа: их стакан будит быстрый цикл
_zone_parts: dict = {"lock": set(), "safe": set()}
_safe_warm = {"ts": 0.0}                       # 🛡 когда последний раз грели соединение с биржей
_wake: dict = {"event": None}
_quick_zone: set = set()                       # 🏃-3: монеты на участке входа — изменение их цены Binance будит быстрый цикл
_quick_px: dict = {}                           # монета -> цена Binance, при которой быстрый цикл будили в прошлый раз
_zap_zone: set = set()                         # 🧮/🪂: то же — монеты, за ценой которых следим прямо сейчас
_clock = time.time                             # часы 🔒 в реальной покупке (в тестах подменяются)


def reset() -> None:
    from src import chain_follow, flip_guard, follow, hf, zapas
    zapas.reset()
    _zap_zone.clear()
    follow.reset()
    chain_follow.reset()
    flip_guard.reset()
    from src import polymarket_client
    polymarket_client.reset_pause()
    hf.reset()
    _k_cache.clear()
    _presign_started.clear()
    _live_ok.clear()
    _warm_started.clear()
    _ping_ms.clear()
    _zone_tokens.clear()
    for s in _zone_parts.values():
        s.clear()
    _safe_warm["ts"] = 0.0
    for k in _fast_warm:
        _fast_warm[k] = 0.0
    _ethc_prev.clear()
    _ethc_hist.clear()
    _quick_zone.clear()
    _quick_px.clear()
    presign.reset()
    _done.clear()
    _why_last.clear()
    _why.clear()
    _live_note.clear()
    _err_notes.clear()
    _bank.update(wallet=None, ts=0.0, error="")
    _stop_day["day"] = None


# ------------------------------------------------------------ настройки ----

def _rs(key: str):
    return runtime_state.get(key)


def on(p: str) -> bool:
    return bool(_rs(f"{p}_on"))


def live(p: str) -> bool:
    return bool(_rs(f"{p}_live"))


def coins(p: str) -> list[str]:
    return runtime_state.coins(p)


def price_range(p: str) -> tuple[float, float]:
    if p == "imp":
        return float(_rs("imp_pmin")), float(_rs("imp_pmax"))
    if p == "ethv":
        return float(_rs("ethv_pmin")), float(_rs("ethv_pmax"))
    if p in CHASE:
        return 0.01, float(_rs(f"{p}_pmax"))
    if p in ("zap", "zaph"):
        return float(_rs("zap_pmin")), float(_rs("zap_pmax"))
    if p in ("zap2", "dip", "ethc4"):
        return float(_rs(f"{p}_pmin")), float(_rs(f"{p}_pmax"))
    if p == "lock":
        return float(_rs("lock_pmin")), float(_rs("lock_pmax"))
    if p == "safe":
        return float(_rs("safe_pmin")), float(_rs("safe_pmax"))
    if p in ("follow", "follow15"):
        return float(_rs("follow_pmin")), float(_rs("follow_pmax"))
    if p in ("followc", "followc15"):
        return float(_rs("followc_pmin")), float(_rs("followc_pmax"))
    return 0.01, 0.99                                           # убранные стратегии (старые ставки в истории)


def chase_win(p: str, asset: str) -> tuple[float, float]:
    """🏃: участок входа, секунд до конца (с, по). У 🏃-3 у ETH — свой: раньше 90 с на архиве пользы нет."""
    k = f"{p}_eth" if p in QUICK and asset == "eth" else p
    return float(_rs(f"{k}_from")), float(_rs(f"{k}_to"))


def chase_win_text(p: str) -> str:
    """«90–30 с», у 🏃-3 — «118–30 с (ETH 90–30 с)»."""
    hi, lo = chase_win(p, "btc")
    s = f"{hi:g}–{lo:g} с"
    eth = chase_win(p, "eth")
    return s if eth == (hi, lo) else s + f" (ETH {eth[0]:g}–{eth[1]:g} с)"


def fee_rate(asset: str, tf: str) -> float:
    return float(settings.FEE_BTC_5M if asset == "btc" and tf in ("5m", "15m") else settings.FEE_OTHER)


def fee_for(asset: str, tf: str, usdc: float, price: float) -> float:
    """Комиссия тейкера за покупку на usdc по цене price: rate × p × (1 − p) на акцию."""
    if not price:
        return 0.0
    return round(fee_rate(asset, tf) * price * (1 - price) * usdc / price, 4)


def mmss(sec: float) -> str:
    sec = max(0, int(round(sec)))
    return f"{sec // 60}:{sec % 60:02d}"


def plural(n: int, one: str, few: str, many: str) -> str:
    n = abs(int(n))
    if n % 10 == 1 and n % 100 != 11:
        return one
    if 2 <= n % 10 <= 4 and not 12 <= n % 100 <= 14:
        return few
    return many


def bets_text(n: int) -> str:
    return f"{n} {plural(n, 'ставка', 'ставки', 'ставок')}"


def safe_rules_text() -> str:
    """«за 6–10 с Z≥3, 10–15 с Z≥4, 15–20 с Z≥6, 20–62 с Z≥12»."""
    lo = int(_rs("safe_to"))
    parts, prev = [], lo
    for sec, z in runtime_state.zrules():
        if sec < lo:
            continue
        parts.append(f"{prev}–{sec} с Z≥{z:g}")
        prev = sec
    return "за " + ", ".join(parts) if parts else "порогов нет"


def follow_skip_on() -> bool:
    return int(_rs("follow_skip_from") or 0) > int(_rs("follow_skip_to") or 0)


def rule_text(p: str) -> str:
    if p in MARGIN:
        from src import zapas
        return zapas.rule_text(p)
    if p == "safe":
        long_c = ", ".join(a.upper() for a in runtime_state.long_coins()) or "ни одной"
        return (f"лидер по формуле Polymarket и запас Z (насколько прогноз итоговой средней дальше страйка, в «сигмах» "
                f"обычного хода цены до конца — по последней минуте Chainlink) не меньше порога: {safe_rules_text()}; "
                f"раньше {settings.SAFE_SHORT_SEC} с до конца — только {long_c}; ask лидера "
                f"{_rs('safe_pmin'):.2f}–{_rs('safe_pmax'):.2f}"
                + ("; по BTC и быстрые цены бирж дают запас не ниже порога" if _rs("safe_fast") else "")
                + f"; до {_rs('safe_tries')} ордеров за окно")
    if p == "imp":
        cap = live_cap("imp")
        return (f"за {mmss(_rs('imp_from'))}–{mmss(_rs('imp_to'))} до конца: отрыв ≥{_rs('imp_atr'):g} ATR, ход за "
                f"{settings.IMP_MOM_SEC} с ≥{_rs('imp_mom'):g}% в ту же сторону, ведущая сторона "
                f"{_rs('imp_pmin'):.2f}–{_rs('imp_pmax'):.2f}"
                + (f"; реальные — только до {cap:.2f}" if cap < float(_rs("imp_pmax")) - 1e-9 else ""))
    if p == "ethv":
        return (f"за {_rs('ethv_from')}–{_rs('ethv_to')} с до конца: лидер ETH по формуле Polymarket стоит "
                f"{_rs('ethv_pmin'):.2f}–{_rs('ethv_pmax'):.2f}, а по архиву при таком запасе Z и времени до конца "
                f"выигрывает чаще, чем стоит, на ≥{_rs('ethv_edge'):.2f} → покупаем лидера; одна ставка на окно")
    if p in CHASE:
        return (f"за {chase_win_text(p)} до конца прогноз итоговой средней"
                + (" (по цене Binance прямо сейчас)" if p in QUICK else "") + " пересёк "
                f"±{_rs(f'{p}_cross'):g}% от страйка, а цена этой стороны ≤{_rs(f'{p}_pmax'):.2f} и дешевле её "
                f"обычной цены при таком отрыве на ≥{_rs(f'{p}_lag'):.2f} → покупаем её; одна ставка на окно")
    if p == "follow":
        return (f"сделка «почерка» кошелька hanbaoji888 в потоке рынка ({', '.join(sorted(_follow_tfs()))}): покупка "
                f"{_rs('follow_pmin'):.2f}–{_rs('follow_pmax'):.2f} размером {_follow_sizes_text()} (акций или $) за "
                f"{_rs('follow_from')}–{_rs('follow_to')} с до конца"
                + (", сторона = лидер по формуле" if _rs("follow_lead") else "")
                + f" → та же сторона по ≤{_rs('follow_pmax'):.2f}, одна ставка на окно"
                + (f"; 🪜 сигнал за ≥{_rs('follow_split_from')} с — сразу {_rs('follow_split_first'):g}% ставки (не "
                   f"меньше 5 акций), остаток через {_rs('follow_split_wait'):g} с, если цена ещё в коридоре и лидер "
                   f"тот же" if _rs("follow_split") else "")
                + (f"; ⏭ первый сигнал за {_rs('follow_skip_to')}–{_rs('follow_skip_from')} с — окно пропускаем"
                   if int(_rs("follow_skip_from") or 0) > int(_rs("follow_skip_to") or 0) else "")
                + (f"; 🛡 хедж{' (только тест)' if _rs('follow_hedge') == 'test' else ''}: запас по быстрым ценам "
                   f"< {_rs('follow_hedge_z'):g}σ и другая сторона ≤{_rs('follow_hedge_max'):.2f} — купить её на "
                   f"столько же акций" if _rs("follow_hedge") in ("on", "test") else ""))
    if p == "followc":
        return (f"покупка кошелька hanbaoji888, увиденная в блокчейне Polygon ({', '.join(sorted(_follow_tfs()))}), "
                f"по {_rs('followc_pmin'):.2f}–{_rs('followc_pmax'):.2f} за {_rs('followc_from')}–{_rs('followc_to')} с "
                f"до конца" + (", сторона = лидер по формуле" if _rs("followc_lead") else "")
                + f" → та же сторона по ≤{_rs('followc_pmax'):.2f}, одна ставка на окно"
                + (f"; ⏭ первая его покупка за {_rs('follow_skip_to')}–{_rs('follow_skip_from')} с — окно пропускаем "
                   f"(как у 👣)" if _rs("followc_skip") and follow_skip_on() else ""))
    if p == "lock":
        gap = float(_rs("lock_gap"))
        return (f"за {_rs('lock_from')}–{_rs('lock_to')} с до конца: лидер по формуле Polymarket (средняя Chainlink за "
                f"последние 60 с против средней за 60 с до старта)" + (f", зазор ≥{gap:g}%" if gap > 0 else "")
                + f", его ask {_rs('lock_pmin'):.2f}–{_rs('lock_pmax'):.2f}; до {_rs('lock_tries')} попыток за окно")
    return META.get(p, {}).get("name", p) + " — стратегия убрана"


# ----------------------------------------------------------- банк и ставка ----

async def refresh_bank(force: bool = False) -> float | None:
    if not settings.POLY_PRIVATE_KEY:
        return None
    now = time.time()
    if not force and now - _bank["ts"] < BANK_REFRESH_SEC:
        return _bank["wallet"]
    _bank["ts"] = now
    try:
        from src import polymarket_client
        val = await polymarket_client.get_usdc_balance()
        if val is not None:
            _bank.update(wallet=float(val), error="")
    except Exception as exc:  # noqa: BLE001
        _bank["error"] = f"{exc}"[:200]
    return _bank["wallet"]


def bank() -> tuple[float | None, str]:
    """(банк для ставок в %, откуда): баланс кошелька, иначе заданный вручную."""
    if _bank["wallet"] is not None:
        return _bank["wallet"], "баланс кошелька"
    m = float(_rs("bank_manual") or 0)
    if m > 0:
        return m, "банк вручную"
    return None, "банк неизвестен"


def stake(p: str) -> float:
    """$ на ставку: фиксированная или % банка (банк неизвестен — фиксированная)."""
    if _rs(f"{p}_mode") == "pct":
        b, _src = bank()
        if b is not None:
            return round(max(0.0, b) * float(_rs(f"{p}_pct")) / 100.0, 2)
    return float(_rs(f"{p}_stake"))


def stake_text(p: str) -> str:
    if _rs(f"{p}_mode") == "pct":
        b, src = bank()
        return f"{_rs(f'{p}_pct'):g}% банка" + (f" (~${stake(p):.2f})" if b is not None else f" ({src} — ${_rs(f'{p}_stake'):g})")
    return f"${_rs(f'{p}_stake'):g}"


def order_usdc(p: str, cap: float) -> float:
    """Ставка, но не меньше 5 акций по потолку (меньший ордер биржа не берёт)."""
    return max(stake(p), round(MIN_ORDER_SHARES * cap + 0.01, 2))


# ------------------------------------------------------------- режим ----

def today_live_pnl(now: float | None = None) -> float:
    now = time.time() if now is None else now
    day = int(now // 86400) * 86400
    return sum(t["pnl_usdc"] or 0.0 for t in storage.trades_since(day - 6 * 3600)
               if not t["dry_run"] and t["settled_ts"] and t["settled_ts"] >= day)


def live_blocked(now: float | None = None) -> str | None:
    if not settings.POLY_PRIVATE_KEY:
        return "нет ключа POLY_PRIVATE_KEY"
    if _rs("dry_run"):
        return "бот в 🧪 DRY RUN"
    s = float(_rs("stop") or 0)
    if s > 0 and today_live_pnl(now) <= -s:
        return f"дневной стоп −${s:g}"
    return None


def mode_text() -> str:
    if _rs("dry_run"):
        return "🧪 DRY RUN — реальных ордеров нет ни у одной стратегии"
    live_s = [META[p]["short"] for p in ORDER if on(p) and live(p)]
    return "🔴 LIVE — реальные: " + (", ".join(live_s) if live_s else "ни одна стратегия (все в 🧪 тесте)")


# ------------------------------------------------------------ условия ----

def _fresh_price(asset: str, now: float) -> float | None:
    price, age = chainlink_feed.latest(asset, now)
    if price is None or age is None or age > settings.CHAINLINK_MAX_AGE_SEC or chainlink_feed.distrust(asset):
        return None
    return float(price)


def _on_official(asset: str, start: int, _strike: float) -> None:
    _k_cache.pop((asset, int(start)), None)       # запомнили свою оценку — следующий расчёт возьмёт официальный страйк


def _forget_strikes(asset: str) -> None:
    """v3.3.13: историю цен монеты переписали (другой источник или новый масштаб бирж) — страйки посчитать заново."""
    for k in [k for k in _k_cache if k[0] == asset]:
        _k_cache.pop(k, None)


chainlink_feed.add_rebuild_listener(_forget_strikes)
exch_feed.add_official_listener(_on_official)


def lag_why(token: str) -> str:
    """v3.3.10: стакан отстаёт от биржи больше BOOK_MAX_LAG_MS — не входим (ни тест, ни реал): цен в нём уже нет —
    реальный FAK не исполнится, а тест «купил» бы по старой цене (так с 14.12 и завышался тест ⚡/🏃).
    v3.3.12: и пока стакан токена пересобирается после сбоя ленты, и если он явно битый (ask ниже bid, ask сторон в сумме
    < 0.99) — тогда же просим свежий снапшот обеих сторон."""
    if book_stream.awaiting(token):
        return "стакан пересобирается после сбоя ленты"
    lim = float(getattr(settings, "BOOK_MAX_LAG_MS", 0) or 0)
    if lim > 0 and book_stream.behind_ms(token) > lim:
        return f"лента биржи отстаёт больше {lim / 1000:g} с"
    if getattr(settings, "BOOK_PAIR_CHECK", True):
        why = book_stream.pair_why(token)
        if why:
            book_stream.resync([token, book_stream.pair_of(token)])
            return why
    return ""


def _ask(token: str, max_age_ms: int) -> tuple[float | None, str]:
    ask = book_stream.best_ask(token)
    if ask is None:
        return None, ("нет продавцов (всё скуплено)" if book_stream.get_book(token) is not None else "нет стакана")
    if not book_stream.is_fresh(token, max_age_ms):
        return None, "стакан не обновлялся"
    why = lag_why(token)
    if why:
        return None, why
    return float(ask), ""


def eval_imp(w, now: float) -> tuple[bool, dict]:
    """⚡ Импульс: (входим?, подробности). w — текущее окно 5m."""
    info = {"t_left": w.end - now}
    if w.strike is None:
        return False, dict(info, why="нет страйка (бот не застал начало окна)")
    price = _fresh_price(w.asset, now)
    if price is None:
        return False, dict(info, why=chainlink_feed.distrust(w.asset) or "нет свежей цены")
    if price == w.strike:
        return False, dict(info, why="цена на страйке")
    side = "UP" if price > w.strike else "DOWN"
    sgn = 1 if side == "UP" else -1
    token = w.up if side == "UP" else w.down
    atr = atr_feed.get(w.asset, now)
    info.update(side=side, token=token, price_now=price, strike=w.strike,
                dist_pct=abs(price - w.strike) / w.strike * 100, atr=atr)
    ask, why = _ask(token, BOOK_MAX_AGE_MS)
    info["ask"] = ask
    lo, hi = price_range("imp")
    if ask is None:
        return False, dict(info, why=why)
    if not lo - 1e-9 <= ask <= hi + 1e-9:
        return False, dict(info, why=f"цена вне {lo:.2f}–{hi:.2f}")
    if not atr:
        return False, dict(info, why="нет ATR (Binance)")
    datr = abs(price - w.strike) / atr
    info["dist_atr"] = datr
    if datr < float(_rs("imp_atr")) - 1e-9:
        return False, dict(info, why=f"отрыв меньше {_rs('imp_atr'):g} ATR")
    past = chainlink_feed.price_at(w.asset, now - settings.IMP_MOM_SEC, tolerance_sec=3.0)
    if past is None:
        return False, dict(info, why="нет цены 20 с назад")
    mom = (price - past) / past * 100 * sgn
    info["mom_pct"] = mom
    if mom < float(_rs("imp_mom")) - 1e-12:
        return False, dict(info, why=f"ход за {settings.IMP_MOM_SEC} с меньше {_rs('imp_mom'):g}%")
    return True, info


def eval_ethv(w, now: float) -> tuple[bool, dict]:
    """🎯 Недооценка ETH: лидер по прогнозу итоговой средней стоит дешевле, чем он по архиву выигрывает (на ≥ ethv_edge)."""
    from src import eth_tables
    info = {"t_left": w.end - now}
    st, why = lock_state(w.asset, w.start, w.end, now)
    if st is None:
        return False, dict(info, why=why)
    token = w.up if st["side"] == "UP" else w.down
    info.update(side=st["side"], token=token, price_now=st["price_now"], strike=round(st["k"], 8),
                dist_pct=st["gap_pct"])
    sig = safe_sigma(w.asset, now, st["price_now"])
    if sig is None:
        return False, dict(info, why="нет цен за последнюю минуту")
    z = abs(st["proj"] - st["k"]) / safe_stdf(sig, info["t_left"])
    fair = eth_tables.value_fair(info["t_left"], z)
    info.update(z=z, fair=fair)
    if fair is None:
        return False, dict(info, why="по архиву мало данных для такого запаса")
    ask, why = _ask(token, BOOK_MAX_AGE_MS)
    info["ask"] = ask
    if ask is None:
        return False, dict(info, why=why)
    lo, hi = price_range("ethv")
    if not lo - 1e-9 <= ask <= hi + 1e-9:
        return False, dict(info, why=f"цена лидера вне {lo:.2f}–{hi:.2f}")
    edge = float(_rs("ethv_edge"))
    if fair - ask < edge - 1e-9:
        return False, dict(info, why=f"рынок не дешевле архива на {edge:.2f}")
    info["note"] = f"лидер по архиву выигрывает {fair * 100:.1f}% (запас Z {z:.2f}), а стоит {ask:.2f}"
    return True, info


_ethc_prev: dict = {}          # 🏃 (монета, старт окна) → отрыв прогноза от страйка на прошлой проверке, %
_ethc_hist: dict = {}          # 🏃 (монета, старт окна) → [(время, отрыв %)] за последние секунды (v3.3.7); у 🏃-3 —
                               # отдельно («монета·сейчас»): её отрыв — по другой цене

ETHC_REF_SEC = 0.9             # пересечение — против отрыва не новее 0.9 с: как при проверке раз в секунду (так её и
                               # проверяли на архиве), только замечаем сразу, а не до 1 с спустя
ETHC_HIST_SEC = 5.0


def _ethc_ref(key: tuple, now: float, dev: float) -> float | None:
    """Отрыв ~1 с назад (последняя точка не новее ETHC_REF_SEC) и запомнить текущий. None — истории ещё нет."""
    h = _ethc_hist.setdefault(key, [])
    same = bool(h) and abs(h[-1][0] - now) < 1e-9       # обе 🏃 в одном тике — точку пишем один раз
    ref = None
    for t, v in reversed(h[:-1] if same else h):
        if t <= now - ETHC_REF_SEC + 1e-9:
            ref = v
            break
    if same:
        h[-1] = (now, dev)
    else:
        h.append((now, dev))
    while len(h) > 1 and h[0][0] < now - ETHC_HIST_SEC and h[1][0] <= now - ETHC_REF_SEC:
        h.pop(0)
    return ref


QUICK_REF_MAX_SEC = 2.5        # 🏃-3: прошлая точка отрыва старше — был перерыв в цене, когда пересекли — не знаем


def quick_state(asset: str, start: int, end: int, now: float) -> tuple[dict | None, str]:
    """🏃-3: страйк и прогноз итоговой средней по спотовой цене Binance прямо сейчас (exch_feed.fast_projection)."""
    from src import fastfeed
    why = chainlink_feed.distrust(asset)
    if why:
        return None, why
    k = lock_k(asset, start)
    if k is None:
        return None, "нет цен за минуту до старта окна"
    mid = fastfeed.spot(asset, int(settings.ETHC3_PRICE_MAX_AGE_MS))
    if mid is None:
        return None, "нет свежей цены Binance"
    pr = exch_feed.fast_projection(asset, end, now, mid)
    if pr is None:
        return None, "цена Binance ещё не сверена или дыра в последней минуте"
    return dict(k=k, proj=pr[0], price_now=pr[2]), ""


def quick_age(asset: str) -> float | None:
    """Сколько секунд назад пришла цена спота Binance (экран 🏃-3)."""
    from src import fastfeed
    return fastfeed.spot_age(asset)


def _chase_state(p: str, w, now: float) -> tuple[dict | None, str]:
    return quick_state(w.asset, w.start, w.end, now) if p in QUICK else lock_state(w.asset, w.start, w.end, now)


def _ethc_check(w, now: float, side: str, dev: float, info: dict, p: str = "ethc") -> tuple[bool, dict]:
    """🏃: цена стороны side ≤ {p}_pmax и дешевле её «обычной» цены при отрыве dev на ≥ {p}_lag."""
    from src import eth_tables
    usual_up = eth_tables.chase_usual_up(info["t_left"], dev, w.asset, fast=p in QUICK)
    if usual_up is None:
        return False, dict(info, why="нет «обычной» цены для такого отрыва")
    token = w.up if side == "UP" else w.down
    usual = usual_up if side == "UP" else 1.0 - usual_up
    ask, why = _ask(token, BOOK_MAX_AGE_MS)
    info.update(side=side, token=token, ask=ask, usual=usual)
    if ask is None:
        return False, dict(info, why=why)
    if p in QUICK and book_stream.behind_ms(token) > settings.ETHC3_MAX_LAG_MS:
        return False, dict(info, why=f"лента биржи отстаёт больше {settings.ETHC3_MAX_LAG_MS / 1000:g} с")
    pmax = float(_rs(f"{p}_pmax"))
    if ask > pmax + 1e-9:
        return False, dict(info, why=f"цена выше {pmax:.2f}")
    lag = float(_rs(f"{p}_lag"))
    if usual - ask < lag - 1e-9:
        return False, dict(info, why=f"рынок не отстаёт на {lag:.2f}")
    info["note"] = (f"отрыв {dev:+.3f}% пересёк ±{_rs(f'{p}_cross'):g}%; обычно {side} стоит {usual:.2f}, "
                    f"а сейчас {ask:.2f}")
    return True, info


def eval_ethc(w, now: float, track_only: bool = False, p: str = "ethc") -> tuple[bool, dict]:
    """🏃 Погоня (p = ethc), 🏃 Погоня-2 (ethc2) и 🏃 Погоня-3 (ethc3): в момент, когда прогноз итоговой средней пересёк
    ±{p}_cross % от страйка (против отрыва ~1 с назад), рынок ещё не догнал — цена этой стороны ниже обычной на ≥ {p}_lag.
    track_only — только запомнить отрыв (до участка). История отрыва у 🏃 и 🏃-2 общая: в одном тике пишут одну точку; у
    🏃-3 — своя: её отрыв считается по цене Binance прямо сейчас."""
    info = {"t_left": w.end - now, "t_min": chase_win(p, w.asset)[1]}
    st, why = _chase_state(p, w, now)
    if st is None:
        return False, dict(info, why=why)
    dev = (st["proj"] - st["k"]) / st["k"] * 100
    info.update(price_now=st["price_now"], strike=round(st["k"], 8), dist_pct=dev)
    key = (f"{w.asset}·сейчас" if p in QUICK else w.asset, w.start)
    if p in QUICK:
        h = _ethc_hist.get(key)
        if h and now - h[-1][0] > QUICK_REF_MAX_SEC:
            h.clear()
    prev = _ethc_ref(key, now, dev)
    _ethc_prev[key] = dev
    if len(_ethc_prev) > 200:
        for k in sorted(_ethc_prev, key=lambda k: k[1])[:100]:
            _ethc_prev.pop(k, None)
            _ethc_hist.pop(k, None)
    if track_only:
        return False, dict(info, why="ещё рано")
    thr = float(_rs(f"{p}_cross"))
    if prev is None:
        return False, dict(info, why="ждём пересечения отрыва")
    if prev <= thr < dev:
        side = "UP"
    elif prev >= -thr > dev:
        side = "DOWN"
    else:
        return False, dict(info, why=f"отрыв не пересекал ±{thr:g}%")
    return _ethc_check(w, now, side, dev, info, p)


def chase_compare_lines(since_ts: int = 0) -> list[str]:
    """Экраны 🏃: тест обоих порогов рядом, по монетам — видно, какой лучше вживую."""
    out = ["🧪 Сравнение (тест): " + " против ".join(f"{META[p]['short']} ±{_rs(f'{p}_cross'):g}%" for p in CHASE)]
    for p in CHASE:
        out.append("  " + stats_line(f"{META[p]['short']} ±{_rs(f'{p}_cross'):g}%", trade_stats(since_ts, False, p)))
        for a in coins(p):
            st = trade_stats(since_ts, False, p, asset=a)
            if st["bets"]:
                out.append("    " + stats_line(a.upper(), st))
    return out


def eval_ethc_hold(w, now: float, side: str, p: str = "ethc") -> tuple[bool, dict]:
    """🏃 повтор реального ордера: пересечение уже было — условие держится, если отрыв всё ещё за порогом в ту же
    сторону и цена всё ещё ниже обычной."""
    info = {"t_left": w.end - now, "t_min": chase_win(p, w.asset)[1]}
    st, why = _chase_state(p, w, now)
    if st is None:
        return False, dict(info, why=why)
    dev = (st["proj"] - st["k"]) / st["k"] * 100
    info.update(price_now=st["price_now"], strike=round(st["k"], 8), dist_pct=dev)
    thr = float(_rs(f"{p}_cross"))
    if (side == "UP" and dev <= thr) or (side == "DOWN" and dev >= -thr):
        return False, dict(info, side=side, why="отрыв вернулся за порог")
    return _ethc_check(w, now, side, dev, info, p)


# ------------------------------------------------------------- вход ----

def dry_fill(token: str, cap: float, usdc: float) -> tuple[float | None, float]:
    """(средняя цена, USDC) покупки на usdc по уровням asks не дороже cap."""
    b = book_stream.get_book(token)
    spent = shares = 0.0
    for price, size in sorted((b or {}).get("asks", {}).items()):
        if price > cap + 1e-9 or spent >= usdc - 1e-9:
            break
        take = min(price * size, usdc - spent)
        spent += take
        shares += take / price
    return (round(spent / shares, 4), round(spent, 2)) if shares > 0 else (None, 0.0)


def _cap(p: str, ask: float) -> float:
    return round(min(ask + PRICE_SLIP, price_range(p)[1]), 2)


def live_cap(p: str) -> float:
    """Потолок цены реальной ставки. У ⚡ — свой (imp_live_pmax): тест ставит по всему диапазону «💲 Цена», реал — только
    до потолка, так что по тесту видно, стоит ли его поднимать (v3.3.5)."""
    hi = price_range(p)[1]
    if p == "imp":
        return min(hi, float(_rs("imp_live_pmax")))
    return hi


def above_live(p: str, ask) -> bool:
    return ask is not None and float(ask) > live_cap(p) + 1e-9


def _task_done(task: asyncio.Task) -> None:
    _tasks.discard(task)
    if not task.cancelled() and task.exception() is not None:
        log.warning("strategies: фоновая задача упала: %s", task.exception())


def _spawn(coro) -> None:
    task = asyncio.create_task(coro)
    _tasks.add(task)
    task.add_done_callback(_task_done)


async def drain() -> None:
    while _tasks:
        await asyncio.gather(*list(_tasks), return_exceptions=True)


def _enter(p: str, asset: str, tf: str, start: int, end: int, slug: str, info: dict, now: float) -> int:
    if p in QUICK:
        return _enter_quick(p, asset, tf, start, end, slug, info, now)
    ask = info["ask"]
    cap = _cap(p, ask)
    usdc = order_usdc(p, cap)
    price, spent = dry_fill(info["token"], cap, usdc)
    key = (p, asset, start)
    if price is None or spent < MIN_TRADE_USDC:
        _why_last[key] = "мало объёма в стакане"
        return 0
    _done[key] = True
    over = above_live(p, ask)
    note = info.get("note") or ""
    if over:
        note = (note + "; " if note else "") + f"выше потолка реала {live_cap(p):.2f} — только тест"
    base = dict(ts=int(now), strategy=p, asset=asset, tf=tf, start_ts=start, end_ts=end, slug=slug,
                side=info["side"], token_id=info["token"], t_left=round(info["t_left"], 1),
                price_now=info.get("price_now"), strike=info.get("strike"),
                dist_pct=round(info["dist_pct"], 4) if info.get("dist_pct") is not None else None,
                dist_atr=round(info["dist_atr"], 3) if info.get("dist_atr") is not None else None,
                mom_pct=round(info["mom_pct"], 4) if info.get("mom_pct") is not None else None, ask=ask,
                z=round(info["z"], 3) if info.get("z") is not None else None)
    tid = storage.trade_log(**base, price=price, size_usdc=spent, shares=round(spent / price, 4),
                            fee_usdc=fee_for(asset, tf, spent, price), dry_run=1, status="DRY",
                            note=note[:300] or None)
    if p in FAST:
        _log_dry_attempt(p, asset, start, info, live_cap(p), usdc, price, spent)
    if on(p) and live(p) and live_coin_ok(p, asset) and not storage.trade_exists(p, asset, start, dry_run=False):
        why = live_blocked(now)
        if why is None and over:
            why = f"цена {ask:.2f} выше потолка реала {live_cap(p):.2f} — ставка только в тесте"
        if why is None:
            if chase_on(p):                 # 🏃 потолок ордера сразу «💰 Реал до»: цена убегает за 1–4 с (v3.3.6)
                real_cap = round(live_cap(p), 2)
                _spawn(_enter_live(p, asset, tf, start, end, info, base, real_cap, order_usdc(p, real_cap), now))
            else:
                _spawn(_enter_live(p, asset, tf, start, end, info, base, min(cap, live_cap(p)), usdc, now))
        else:
            _live_note[p].update(why=why, ts=now)
    return 1 if tid else 0


FAST = ("imp",) + CHASE          # стратегии с быстрым входом: быстрый цикл, 🏃 Догон, готовые ордера, журнал попыток


# ---------------------------------- 🏃 Погоня-3: честный тест (v3.3.14) ----

QUICK_PATH_AT = (0.1, 0.2, 0.3, 0.5, 1.0)     # через сколько секунд после сигнала записать ask — видно, как быстро уходит цена


def _enter_quick(p: str, asset: str, tf: str, start: int, end: int, slug: str, info: dict, now: float) -> int:
    """Сигнал 🏃-3: реальный ордер (если стратегия 🔴) уходит сразу — без записи в базу перед ним, а тест покупает по
    стакану, какой будет через ETHC3_TEST_DELAY_MS, — столько реальный ордер идёт до биржи. Рынок догоняет Binance за доли
    секунды, и тест «по цене сигнала» обещал бы покупки, которых на деле нет."""
    ask, token = info["ask"], info["token"]
    _done[(p, asset, start)] = True
    base = dict(ts=int(now), strategy=p, asset=asset, tf=tf, start_ts=start, end_ts=end, slug=slug, side=info["side"],
                token_id=token, t_left=round(info["t_left"], 1), price_now=info.get("price_now"), strike=info.get("strike"),
                dist_pct=round(info["dist_pct"], 4) if info.get("dist_pct") is not None else None, ask=ask)
    cap = round(live_cap(p), 2) if chase_on(p) else min(_cap(p, ask), live_cap(p))
    usdc = order_usdc(p, cap)
    if on(p) and live(p) and live_coin_ok(p, asset):
        ready = _live_ok.get((p, asset, start))              # узнали заранее, на подходе к участку (_fast_prep)
        if ready is None:
            ready = live_blocked(now) is None and not storage.trade_exists(p, asset, start, dry_run=False)
        if ready and not _rs("dry_run"):
            _spawn(_enter_live(p, asset, tf, start, end, info, base, cap, usdc, now))
        else:
            _live_note[p].update(why=live_blocked(now) or "в этом окне реальная ставка уже была", ts=now)
    ctx = {"t0": time.monotonic(), "att": None, "book": _book_now(token)}
    try:
        asyncio.get_running_loop()
    except RuntimeError:                # вне цикла событий (разбор, синхронные тесты) — без ожидания и повторов
        price, spent = dry_fill(token, cap, usdc)
        _sim_log(base, info, asset, tf, price, spent, 1, "")
        return 1
    _spawn(_quick_path(ctx, token))
    _spawn(_enter_sim(p, asset, tf, start, info, base, cap, usdc, now, ctx))
    return 1


def _sim_log(base: dict, info: dict, asset: str, tf: str, price, spent: float, tries: int, last: str) -> int | None:
    """Строка теста 🏃-3: купил бы (DRY) или не успел (SKIP_NOFILL, в счёт ставок не идёт)."""
    note = info.get("note") or ""
    ok = price is not None and spent >= MIN_TRADE_USDC
    tail = (f"купил бы через {settings.ETHC3_TEST_DELAY_MS} мс" + (f", {'со' if tries == 2 else 'с'} {tries}-го ордера" if tries > 1 else "")) if ok else (
        f"не успел бы: {last or 'цена ушла'}")
    note = (note + "; " if note else "") + tail
    if not ok:
        return storage.trade_log(**base, price=None, size_usdc=0.0, shares=0.0, fee_usdc=0.0, dry_run=1,
                                 status="SKIP_NOFILL", note=note[:300])
    return storage.trade_log(**base, price=price, size_usdc=round(spent, 2), shares=round(spent / price, 4),
                             fee_usdc=fee_for(asset, tf, spent, price), dry_run=1, status="DRY", note=note[:300])


async def _enter_sim(p: str, asset: str, tf: str, start: int, info: dict, base: dict, cap: float, usdc: float, now: float,
                     ctx: dict) -> int | None:
    """Тест 🏃-3 ведёт себя как _enter_live: «ордер» доходит через ETHC3_TEST_DELAY_MS и берёт из стакана всё не дороже
    потолка; не хватило — снова через LIVE_RETRY_SEC, пока условие держится и участок не кончился."""
    t0 = ctx["t0"]
    token, side = info["token"], info["side"]
    delay = max(0.0, float(settings.ETHC3_TEST_DELAY_MS) / 1000.0)
    spent = shares = 0.0
    tries, last, first = 0, "", None
    cur_cap, cur_ask = cap, info["ask"]
    rounds, wait = (1000, MARGIN_POLL_SEC) if p in MARGIN else (LIVE_MAX_TRIES, LIVE_RETRY_SEC)
    for i in range(rounds):
        if tries >= LIVE_MAX_TRIES:
            break
        t_now = now + (time.monotonic() - t0)
        if i:
            ok, again = _reeval(p, asset, start, t_now, side)
            if again.get("t_left") is None or not _phase_open(p, again):
                last = last or again.get("why") or "участок входа кончился"
                break
            if not ok or again.get("side") != side:
                last = last or again.get("why") or "сторона сменилась"
                if spent > 0 and p in MARGIN:         # 🧮/🪂: часть купили, условие ушло — больше не добираем (дальше 🛑)
                    break
                await asyncio.sleep(wait)
                continue
            cur_ask = again["ask"]
            cur_cap = round(live_cap(p), 2) if chase_on(p) else min(_cap(p, cur_ask), live_cap(p))
        left = round(usdc - spent, 2)
        if left < max(1.0, round(MIN_ORDER_SHARES * cur_cap + 0.01, 2)):
            break
        tries += 1
        await asyncio.sleep(delay if i else max(0.0, delay - (time.monotonic() - t0)))
        behind = book_stream.behind_ms(token)
        if behind > 50:                          # наш стакан отстаёт — то, что видел бы ордер, придёт к нам позже
            await asyncio.sleep(min(1.0, behind / 1000))
        why = lag_why(token)
        price, got = (None, 0.0) if why else dry_fill(token, cur_cap, left)
        if i == 0:                                           # журнал: сигнал и что дал бы первый ордер
            ctx["att"] = _att_log(ts=now, try_no=0, mode="dry", path="sim", strategy=p, asset=asset, start_ts=start,
                                  side=side, t_left=round(info["t_left"], 3), ask=info["ask"], cap=cur_cap, usdc=usdc,
                                  price_now=info.get("price_now"), latency_ms=round(delay * 1000, 1), filled_usdc=got,
                                  filled_shares=round(got / price, 4) if price else 0.0, fill_price=price,
                                  status="DRY" if price else "NOFILL", error=why or None, **ctx["book"])
        if price is None:
            ask_now = book_stream.best_ask(token)
            last = last or why or (f"через {settings.ETHC3_TEST_DELAY_MS} мс цена уже "
                                   + (f"{ask_now:.2f}" if ask_now is not None else "—") + f" (потолок {cur_cap:.2f})")
        else:
            if first is None:
                first = (t_now, cur_ask)
            spent += got
            shares += got / price
            if usdc - spent < max(1.0, round(MIN_ORDER_SHARES * cur_cap + 0.01, 2)):
                break
        await asyncio.sleep(LIVE_RETRY_SEC)
    if first is not None:
        base = dict(base, ts=int(first[0]), t_left=round(info["t_left"] - (first[0] - now), 1), ask=first[1])
    return _sim_log(base, info, asset, tf, round(spent / shares, 4) if shares > 0 else None, spent, tries, last)


async def _quick_path(ctx: dict, token: str) -> None:
    """Ask стороны через 0.1 … 1 с после сигнала — в журнал: за сколько рынок догоняет Binance и какая скорость нужна."""
    out = {}
    for d in QUICK_PATH_AT:
        await asyncio.sleep(max(0.0, d - (time.monotonic() - ctx["t0"])))
        ask = book_stream.best_ask(token)
        out[d] = float(ask) if ask is not None else None
    if ctx["att"] is None:
        return
    try:
        storage.lock_attempt_update(ctx["att"], ask_after_05=out[0.5], ask_after_1=out[1.0], ask_path=" ".join(
            f"{d:g}:{'-' if v is None else format(v, '.3g')}" for d, v in out.items()))
    except Exception as exc:  # noqa: BLE001
        log.debug("журнал 🏃-3: %s", exc)


def parse_path(txt) -> dict:
    """«0.1:0.55 0.2:0.6 0.3:-» → {0.1: 0.55, 0.2: 0.6, 0.3: None}."""
    out = {}
    for part in str(txt or "").split():
        a, _, b = part.partition(":")
        try:
            out[float(a)] = None if b == "-" else float(b)
        except ValueError:
            continue
    return out


def quick_lines(since_ts: float = 0, until_ts: float | None = None, p: str = "ethc3") -> list[str]:
    """Экран 🏃-3: сколько сигналов, у скольких цена ещё была бы доступна через 0.1–1 с, сколько «не успел» и что с ними."""
    rows = storage.lock_attempts(since_ts, "dry", until_ts, strategy=p)
    if not rows:
        return []
    out = []
    paths = [(parse_path(r.get("ask_path")), r["cap"] or 0.99) for r in rows if r.get("ask_path")]
    if paths:
        def share(d):
            return sum(1 for pt, cap in paths if pt.get(d) is not None and pt[d] <= cap + 1e-9)
        out.append(f"Сигналов: {len(rows)}; цена ещё ≤ потолка через " + ", ".join(
            f"{d:g} с — {share(d)}" for d in QUICK_PATH_AT) + f" (из {len(paths)})")
    else:
        out.append(f"Сигналов: {len(rows)}")
    sk = [t for t in storage.trades_since(int(since_ts), p) if t["dry_run"] and str(t["status"] or "").startswith("SKIP")
          and (until_ts is None or t["ts"] < until_ts)]
    if sk:
        done = [t for t in sk if t["outcome"]]
        out.append(f"Не успел бы купить: {len(sk)}" + (
            f" (выиграли бы {sum(1 for t in done if t['outcome'] == t['side'])} из {len(done)})" if done else ""))
    return out


def quick_split_lines(since_ts: int = 0, p: str = "ethc3") -> list[str]:
    """🏃-3: тест BTC отдельно до и после 90 с до конца — видно, стоит ли входить так рано."""
    out = []
    for a in coins(p):
        hi, _lo = chase_win(p, a)
        if hi <= 90:
            continue
        rows = [t for t in storage.trades_since(int(since_ts), p) if t["dry_run"] and t["asset"] == a]
        far = [t for t in rows if (t["t_left"] or 0) > 90]
        near = [t for t in rows if (t["t_left"] or 0) <= 90]
        if any(_is_buy(t) for t in rows):
            out.append(stats_line(f"{a.upper()} раньше 90 с до конца", _stats(far)))
            out.append(stats_line(f"{a.upper()} за 90 с и позже", _stats(near)))
    return out


def live_coins(p: str) -> list[str]:
    """🏃 и 🪂: монеты реальных ставок («💰 Реал», ethc_live_coins); у остальных стратегий — все их монеты."""
    if p in CHASE + ("dip", "ethc4"):
        return [a for a in str(_rs(f"{p}_live_coins") or "").split(",") if a]
    return coins("zap" if p == "zaph" else p)


def live_coin_ok(p: str, asset: str) -> bool:
    return asset in live_coins(p)


def chase_on(p: str = "imp") -> bool:
    """🏃 Догон: реальный ордер сразу с потолком цены стратегии (⚡ — «💰 Реал до», 🏃 Погоня — «💲 Цена до»), а не по ask
    сигнала + 1¢. ⚡ (v3.3.6): реальные 15–17.12 до 0.70 — исполнилось 2 попытки из 17, цена за 1–4 с уходила вверх
    (0.62 → 0.76 → 0.89), а не исполнившиеся выиграли бы в 80% случаев. 🏃 (v3.3.7): тест 14–17.12 — цена после сигнала
    убегает за 2–4 с (0.10 → 0.67, 0.52 → 0.90)."""
    return p in MARGIN or (p in FAST and bool(_rs(f"{p}_chase")))


def _fast_cfg(p: str) -> dict:
    """Настройки быстрого входа стратегии (⚡ — IMP_*, 🏃 — ETHC_*)."""
    pre = "IMP" if p == "imp" else "ETHC"
    g = lambda k: getattr(settings, f"{pre}_{k}")  # noqa: E731
    return {"poll_ms": g("POLL_MS"), "presign": g("PRESIGN"), "presign_n": g("PRESIGN_N"),
            "lead": g("PRESIGN_LEAD_SEC"), "warm_every": g("WARM_EVERY_SEC")}


def _levels_txt(levels) -> str | None:
    """[(0.57, 169.0), (0.58, 40.0)] → «0.57×169 0.58×40» (журнал попыток)."""
    out = [f"{float(p):.3g}×{float(q):.0f}" for p, q in (levels or [])]
    return " ".join(out) or None


def _book_now(token: str) -> dict:
    """Стакан прямо перед ордером: лучший ask, объём на нём (акций), возраст стакана (мс), 3 лучших уровня asks и на
    сколько мс последнее изменение стакана пришло позже отметки биржи — для журнала попыток."""
    try:
        _bid, _bsz, ask, asz = book_stream.top_of_book(token)
        b = book_stream.get_book(token) or {}
        age = book_stream.now_ms() - b["received_ms"] if b.get("received_ms") else None
        return {"ask_send": ask, "ask_size": asz, "book_age_ms": float(age) if age is not None else None,
                "asks3": _levels_txt(book_stream.top_asks(token, 3)), "feed_lag_ms": book_stream.feed_lag_ms(token)}
    except Exception:  # noqa: BLE001 — журнал не должен мешать покупке
        return {"ask_send": None, "ask_size": None, "book_age_ms": None}


NOFILL_PROBE_TIMEOUT = 3.0     # REST-стакан после «не исполнился» — ждём не дольше


def _trades_txt(trades: list, t_send_ms: int) -> str:
    """Сделки других по токену рядом с нашим ордером: «2: +120мс 0.57×169 BUY; +310мс 0.58×40 BUY» (мс от отправки)."""
    if not trades:
        return "0"
    parts = [f"{t[0] - t_send_ms:+d}мс {t[2]:.3g}×{t[3]:.0f}" + (f" {t[4]}" if t[4] else "") for t in trades[-6:]]
    return f"{len(trades)}: " + "; ".join(parts)


async def _nofill_probe(att_id: int | None, token: str, t_send: float) -> None:
    """«Не исполнился» (v3.3.10): что видит сама биржа. Сразу — наш стакан; затем стакан биржи по REST (3 лучших уровня
    asks и через сколько мс от отправки пришёл) и сделки других по этому токену от 0.5 с до нашего ордера до ответа
    REST. Отличает: цену купили прямо перед нами (сделки есть, уровня нет), наш стакан старый (на REST уровня нет, сделок
    нет), или уровень есть и у нас, и на REST, а биржа ответила «нечего купить»."""
    if not att_id:
        return
    from src import polymarket_client
    t_send_ms = book_stream.now_ms() - int((time.monotonic() - t_send) * 1000)
    fields: dict = {"ws_asks3_after": _levels_txt(book_stream.top_asks(token, 3))}
    try:
        snap = await asyncio.wait_for(polymarket_client.get_orderbook(token), NOFILL_PROBE_TIMEOUT)
        fields["rest_asks3"] = _levels_txt((snap.asks or [])[:3]) or "пусто"
        fields["rest_ms"] = round((time.monotonic() - t_send) * 1000, 1)
    except Exception as exc:  # noqa: BLE001 — разбор не должен мешать торговле
        fields["rest_asks3"] = f"ошибка: {exc}"[:120]
    fields["trades_near"] = _trades_txt(book_stream.recent_trades(token, t_send_ms - 500), t_send_ms)[:300]
    try:
        storage.lock_attempt_update(att_id, **fields)
    except Exception as exc:  # noqa: BLE001
        log.debug("разбор «не исполнился»: %s", exc)


def _att_log(**f) -> int | None:
    try:
        return storage.lock_attempt_log(**f)
    except Exception as exc:  # noqa: BLE001 — журнал не должен мешать покупке
        log.warning("журнал попыток: %s", exc)
        return None


def _log_dry_attempt(p: str, asset: str, start: int, info: dict, cap: float, usdc: float, price, spent: float) -> None:
    """Тест-сигнал — строка в lock_attempts (mode=dry): ask сигнала, стакан в этот момент и ask через 0.5 и 1 с — держится
    ли цена не выше потолка реала (успел бы реальный ордер)."""
    att = _att_log(ts=_clock(), try_no=0, mode="dry", path="dry", strategy=p, asset=asset, start_ts=start,
                   side=info["side"], t_left=round(info["t_left"], 3), ask=info.get("ask"), cap=round(cap, 2),
                   usdc=usdc, price_now=info.get("price_now"), filled_usdc=spent,
                   filled_shares=round(spent / price, 4) if price else 0.0, fill_price=price, status="DRY",
                   **_book_now(info["token"]))
    if att is None:
        return
    try:
        asyncio.get_running_loop()
    except RuntimeError:                # вне цикла событий (разбор, синхронные тесты) — без проверки через 0.5 и 1 с
        return
    _spawn(_lock_dry_check(att, info["token"]))


def _reeval(p: str, asset: str, start: int, now: float, side: str | None = None) -> tuple[bool, dict]:
    w = windows.current(asset, now)
    if w is None or w.start != start:
        return False, {"why": "окно сменилось"}
    if p == "imp":
        return eval_imp(w, now)
    if p == "ethv":
        return eval_ethv(w, now)
    if p in CHASE:
        return eval_ethc_hold(w, now, side or "UP", p)
    if p in MARGIN:
        from src import zapas
        return zapas.recheck(p, w, now, side)
    return False, {"why": "стратегия убрана"}


def _phase_open(p: str, info: dict) -> bool:
    t = info.get("t_left", 0)
    if p in CHASE + MARGIN and "t_min" in info:   # 🏃: участок у монет может быть свой
        return info["t_min"] - 1e-9 <= t
    if p in ("imp", "ethv") + CHASE:
        return float(_rs(f"{p}_to")) - 1e-9 <= t
    return False


async def _live_buy(token: str, cap: float, usdc: float, meta: dict | None = None):
    """Реальная покупка FAK не дороже cap: (USDC, акций, id, статус) или None (не исполнилась; ответ биржи — в
    meta["nofill"])."""
    from src import polymarket_client
    tick = book_stream.tick_size(token)
    cap = polymarket_client.round_price_for_buy(cap, tick)
    try:
        resp = await polymarket_client.place_buy_order(token, cap, usdc, tick, order_type="FAK")
    except Exception as exc:  # noqa: BLE001
        if polymarket_client.is_no_fill_error(exc):
            if meta is not None:
                meta["nofill"] = f"{exc}"[:200]
            return None
        raise
    return _parse_buy(resp, polymarket_client.buy_amount(usdc, cap) or usdc, cap, meta)


async def _live_order(p: str, token: str, cap: float, usdc: float, meta: dict):
    """Один реальный FAK не дороже cap: (USDC, акций, id, статус) или None — не исполнился. ⚡ и 🏃 с Догоном — готовым
    (подписанным заранее) ордером, если он есть в пуле: потолок известен заранее (v3.3.6–3.3.7). meta["path"] — как ушёл."""
    from src import polymarket_client
    if p in FAST + MARGIN and _fast_cfg(p)["presign"] and chase_on(p):
        try:
            resp, sent = await _lock_send(token, cap, usdc, meta, use_presign=True)
        except Exception as exc:  # noqa: BLE001
            if polymarket_client.is_no_fill_error(exc):
                meta["nofill"] = f"{exc}"[:200]             # v3.3.10: ответ биржи — в журнал попыток
                return None
            raise
        return _parse_buy(resp, sent, cap, meta)
    meta["path"] = "normal"
    return await _live_buy(token, cap, usdc, meta)


_NOFILL_STATUSES = ("unmatched", "canceled", "cancelled", "killed", "expired")


def _parse_buy(resp, sent: float, cap: float, meta: dict | None = None):
    """(USDC, акций, id, статус) из ответа биржи на BUY или None — не исполнилось (статус — в meta["nofill"]). Сумм в
    ответе нет (или статус delayed) — считаем, что ушло sent по потолку."""
    from src import polymarket_client
    oid = polymarket_client.response_field(resp, "order_id") or polymarket_client.response_field(resp, "orderID")
    status = str(polymarket_client.response_field(resp, "status") or "matched")
    amounts = polymarket_client.filled_amounts(resp)
    if amounts is None and status.lower() in _NOFILL_STATUSES:
        if meta is not None:
            err = polymarket_client.response_field(resp, "errorMsg") or polymarket_client.response_field(resp, "error")
            meta["nofill"] = (f"статус {status}" + (f": {err}" if err else ""))[:200]
        return None
    if amounts is None or status.lower() == "delayed" or (amounts[0] <= 0 and status.lower() == "matched"):
        spent, shares = sent, sent / cap
    else:
        spent, shares = amounts
    if spent <= 0:
        return None
    return round(spent, 2), shares, str(oid or ""), status


async def notify(text: str) -> None:
    try:
        from src import telegram_ui
        await telegram_ui.notify(text)
    except Exception:  # noqa: BLE001
        pass


async def _pause_note(exc: BaseException) -> None:
    """⏸ Биржа на паузе: запомнить (новые реальные ордера не шлём PAUSE_SEC с) и сказать один раз за паузу."""
    from src import polymarket_client
    if isinstance(exc, polymarket_client.ExchangePaused):
        return
    if polymarket_client.note_pause(exc):
        await notify(f"⏸ Биржа Polymarket не принимает ордера («{str(exc)[:120]}») — это пауза самой биржи "
                     f"(перезапуск, обслуживание или сбой), не ошибка бота. Реальные ордера не шлю "
                     f"{int(polymarket_client.PAUSE_SEC)} с, потом пробую снова; предподпись не выключаю. "
                     f"Подробности — polymarket.com.")


async def _notify_error(p: str, asset: str, exc: BaseException) -> None:
    key = f"{p}:{exc}".strip().lower()[:80]
    now = time.time()
    if now - _err_notes.get(key, 0.0) < ERROR_NOTE_EVERY_SEC:
        return
    _err_notes[key] = now
    await notify(f"❌ {META[p]['short']} {asset.upper()}: ошибка ордера — {exc}"[:400])


async def _enter_live(p: str, asset: str, tf: str, start: int, end: int, info: dict, base: dict, cap: float,
                      usdc: float, now: float) -> int | None:
    """Реальная покупка: не исполнилось целиком — снова через LIVE_RETRY_SEC, пока условие держится и участок входа не
    кончился; добираем до суммы ставки. В Telegram — итог покупки.
    v3.3.6: каждый ордер — строка в lock_attempts (путь, стакан прямо перед отправкой, ответ биржи, мс от сигнала,
    исполнилось ли, ask через 0.5 и 1 с); у ⚡ с 🏃 Догоном потолок всех ордеров — «💰 Реал до» и ордера готовые
    (подписаны заранее); пауза биржи — стоп без лишних попыток."""
    from src import polymarket_client
    t0 = time.monotonic()
    token, side = info["token"], info["side"]
    spent = shares = 0.0
    oids: list[str] = []
    status, last = "", ""
    orders = errors = 0
    first_fill = None
    chase = chase_on(p)
    cur_cap, cur_ask, cur = cap, info["ask"], info
    rounds, wait = (1000, MARGIN_POLL_SEC) if p in MARGIN else (LIVE_MAX_TRIES, LIVE_RETRY_SEC)
    for i in range(rounds):
        if orders >= LIVE_MAX_TRIES:
            break
        t_now = now + (time.monotonic() - t0)
        if i:
            ok, again = _reeval(p, asset, start, t_now, side)
            if again.get("t_left") is None or not _phase_open(p, again):
                last = last or again.get("why") or "участок входа кончился"
                break
            if not ok or again.get("side") != side:
                last = again.get("why") or "сторона сменилась"
                if spent > 0 and p in MARGIN:         # 🧮/🪂: часть купили, условие ушло — больше не добираем (дальше 🛑)
                    break
                await asyncio.sleep(wait)
                continue
            cur, cur_ask = again, again["ask"]
            if above_live(p, cur_ask):
                last = f"цена {cur_ask:.2f} выше потолка реала {live_cap(p):.2f}"
                await asyncio.sleep(LIVE_RETRY_SEC)
                continue
            cur_cap = round(live_cap(p), 2) if chase else min(_cap(p, cur_ask), live_cap(p))
        left = round(usdc - spent, 2)
        if left < max(1.0, round(MIN_ORDER_SHARES * cur_cap + 0.01, 2)):
            break
        orders += 1
        meta = {"path": ""}
        book_before = _book_now(token)
        ts_send = time.monotonic()
        res, err = None, None
        try:
            res = await _live_order(p, token, cur_cap, left, meta)
        except Exception as exc:  # noqa: BLE001
            err = exc
        row = dict(ts=_clock(), try_no=orders, mode="live", path=meta["path"] or "?", strategy=p, asset=asset,
                   start_ts=start, side=side, t_left=round(float(cur.get("t_left") or 0.0), 3), ask=cur_ask,
                   cap=cur_cap, usdc=left, price_now=cur.get("price_now"),
                   latency_ms=round((time.monotonic() - ts_send) * 1000, 1),
                   since_signal_ms=round((ts_send - t0) * 1000, 1), **book_before)
        if err is not None:
            if polymarket_client.is_pause_error(err):           # ⏸ пауза биржи — дальше в этом окне не дёргаем
                _att_log(**row, status="PAUSED", error=f"{err}"[:200], filled_usdc=0.0)
                last = "⏸ биржа на паузе"
                await _pause_note(err)
                break
            att = _att_log(**row, status="ERROR", error=f"{err}"[:200], filled_usdc=0.0)
            last = f"ошибка: {err}"[:200]
            errors += 1
            if polymarket_client.is_fatal_error(err) or errors >= LIVE_MAX_ERRORS:
                await _notify_error(p, asset, err)
                break
            await asyncio.sleep(LIVE_RETRY_SEC)
            continue
        errors = 0
        if res is None:
            att = _att_log(**row, status="NOFILL", error=meta.get("nofill"), filled_usdc=0.0)
            last = f"не исполнился по ≤{cur_cap:.2f}"
            _spawn(_nofill_probe(att, token, ts_send))
        else:
            got, got_shares, oid, status = res
            att = _att_log(**row, status="FILLED", filled_usdc=round(got, 4), filled_shares=round(got_shares, 4),
                           fill_price=round(got / got_shares, 4) if got_shares else None)
            if first_fill is None:
                first_fill = (t_now, cur_ask)
            spent += got
            shares += got_shares
            if oid:
                oids.append(oid)
        if att is not None:
            _spawn(_lock_dry_check(att, token, ts_send))
        if res is not None and usdc - spent < max(1.0, round(MIN_ORDER_SHARES * cur_cap + 0.01, 2)):
            break
        await asyncio.sleep(LIVE_RETRY_SEC)
    note = f"ордеров {orders}" + (f"; {last}" if last and spent < usdc - 0.05 else "")
    if spent <= 0:
        storage.trade_log(**base, price=None, size_usdc=0.0, shares=0.0, fee_usdc=0.0, dry_run=0,
                          status="SKIP_NOFILL", note=note[:300])
        _live_note[p].update(why=last or "не исполнилось", ts=time.time())
        return None
    price = round(spent / shares, 4) if shares > 0 else cur_cap
    t_fill, ask_fill = first_fill or (now, info["ask"])
    row = dict(base, ts=int(t_fill), t_left=round(info["t_left"] - (t_fill - now), 1), ask=ask_fill)
    tid = storage.trade_log(**row, price=price, size_usdc=round(spent, 2), shares=round(shares, 4),
                            fee_usdc=fee_for(asset, tf, spent, price), dry_run=0, status=status or "matched",
                            order_id=",".join(oids)[:500], note=note[:300])
    _spawn(refresh_bank(force=True))
    text = (f"✅ {META[p]['short']} {asset.upper()}: {side} ${spent:.2f} по {price:.3f}"
            + (f" за {mmss(row['t_left'])} до конца" if row["t_left"] else "")
            + (f", запас {row['z']:.1f}" if p in MARGIN and row.get("z") is not None else ""))
    if p in MARGIN:                                # сначала вернуть ставку (🛑 следит за ней), сообщение — следом
        _spawn(notify(text))
        return tid
    await notify(text)
    return tid


# ---------------------------------------------------------------- тик ----

def _check_done(key: tuple) -> bool:
    """После рестарта в том же окне — не дублируем: в базе уже есть тестовая ставка."""
    if key in _done:
        return _done[key]
    p, asset, start = key
    _done[key] = storage.trade_exists(p, asset, start, dry_run=True)
    return _done[key]


def _passed(key: tuple) -> None:
    """Участок входа прошёл без ставки — причина в счётчик (для экрана «почему нет ставок»)."""
    if not _done.get(key):
        _done[key] = True
        why = _why_last.pop(key, "")
        if why:
            _why[key[0]][why] += 1


def tick(now: float | None = None) -> int:
    """Проверка всех стратегий по всем их монетам. Возвращает, сколько тестовых ставок записали."""
    now = time.time() if now is None else now
    done = 0
    if on("imp"):
        hi, lo = float(_rs("imp_from")), float(_rs("imp_to"))
        for asset in coins("imp"):
            w = windows.current(asset, now)
            if w is None:
                continue
            key = ("imp", asset, w.start)
            t_left = w.end - now
            if t_left > hi + 1e-9 or _check_done(key):
                continue
            if t_left < lo - 1e-9:
                _passed(key)
                continue
            ok, info = eval_imp(w, now)
            if ok:
                done += _enter("imp", asset, "5m", w.start, w.end, w.slug, info, now)
            else:
                _why_last[key] = info["why"]
    if on("ethv"):
        hi, lo = float(_rs("ethv_from")), float(_rs("ethv_to"))
        for asset in coins("ethv"):
            w = windows.current(asset, now)
            if w is None:
                continue
            key = ("ethv", asset, w.start)
            t_left = w.end - now
            if t_left > hi + 1e-9 or _check_done(key):
                continue
            if t_left < lo - 1e-9:
                _passed(key)
                continue
            ok, info = eval_ethv(w, now)
            if ok:
                done += _enter("ethv", asset, "5m", w.start, w.end, w.slug, info, now)
            else:
                _why_last[key] = info["why"]
    for cp in CHASE:
        if not on(cp):
            continue
        for asset in coins(cp):
            hi, lo = chase_win(cp, asset)
            w = windows.current(asset, now)
            if w is None:
                continue
            key = (cp, asset, w.start)
            t_left = w.end - now
            if t_left > hi + 5 + 1e-9 or _check_done(key):
                continue
            if t_left < lo - 1e-9:
                _passed(key)
                continue
            ok, info = eval_ethc(w, now, track_only=t_left > hi + 1e-9, p=cp)   # чуть до участка — только помнить отрыв
            if ok:
                done += _enter(cp, asset, "5m", w.start, w.end, w.slug, info, now)
            elif t_left <= hi + 1e-9:
                _why_last[key] = info["why"]
    if len(_done) > 20000:
        for k in sorted(_done, key=lambda k: k[2])[:10000]:
            _done.pop(k, None)
    return done


# ------------------------------------------------------------ 🔒 Замок ----

def _follow_sizes_text() -> str:
    from src import follow
    return follow.sizes_text()


def _follow_tfs() -> set:
    return {x.strip() for x in str(_rs("follow_tf") or "").split(",") if x.strip()}


def lock_k(asset: str, start: int) -> float | None:
    """Страйк окна по формуле Polymarket — средняя Chainlink за 60 с до старта (chainlink_feed.boundary_avg), а есть
    официальный (Gamma) — он сам. Посчитанный запоминаем."""
    key = (asset, int(start))
    v = _k_cache.get(key)
    if v is None:
        v = exch_feed.trusted_strike(asset, start)
        if v is None:
            v = chainlink_feed.boundary_avg(asset, start)
        if v is not None:
            if len(_k_cache) > 5000:
                _k_cache.clear()
            _k_cache[key] = v
    return v


def lock_state(asset: str, start: int, end: int, now: float) -> tuple[dict | None, str]:
    """Прогноз исхода по формуле Polymarket на момент now: страйк k, прогноз итоговой средней proj (набранная часть
    средней последних 60 с + текущая цена на остаток), лидер, зазор |proj−k| в %, запас до переворота flip_pct (на
    сколько % должна в среднем сместиться цена на остатке, чтобы лидер сменился). (None, причина) — считать не по чему."""
    why = chainlink_feed.distrust(asset)             # v3.3.13: цена бирж не сошлась с официальным страйком
    if why:
        return None, why
    k = lock_k(asset, start)
    if k is None:
        return None, "нет цен за минуту до старта окна"
    price, age = chainlink_feed.latest(asset, now)
    if price is None or age is None or age > settings.LOCK_CL_MAX_AGE_SEC:
        return None, "нет свежей цены"
    price = float(price)
    t_left = end - now
    pr = chainlink_feed.projection(asset, end, now, price)
    if pr is None:
        return None, "дыра в ценах за последнюю минуту"
    proj, frac, part = pr
    if proj == k:
        return None, "прогноз ровно на страйке"
    side = "UP" if proj > k else "DOWN"
    sgn = 1 if side == "UP" else -1
    if frac < 1:
        need = (k - frac * (part or 0.0)) / (1 - frac)
        flip = (price - need) / price * 100 * sgn
    else:
        flip = 99.0
    return dict(k=k, proj=proj, frac=frac, part=part, price_now=price, side=side,
                gap_pct=abs(proj - k) / k * 100, flip_pct=flip, t_left=t_left), ""


def exch_gap_why(asset: str, st: dict) -> str:
    """v3.3.13, 🔒/🛡 без Chainlink: у самого страйка ошибка цены бирж может поменять сторону — ближе min_gap не входим."""
    mg = chainlink_feed.min_gap(asset)
    return f"цена бирж вместо Chainlink: нужен зазор ≥{mg:g}%" if st["gap_pct"] < mg - 1e-12 else ""


def eval_lock(w, now: float) -> tuple[bool, dict]:
    """🔒 Замок: (входим?, подробности). w — текущее окно 5m."""
    info = {"t_left": w.end - now}
    st, why = lock_state(w.asset, w.start, w.end, now)
    if st is None:
        return False, dict(info, why=why)
    token = w.up if st["side"] == "UP" else w.down
    info.update(st, token=token, strike=st["k"], dist_pct=st["gap_pct"])
    gap = float(_rs("lock_gap"))
    if st["gap_pct"] < gap - 1e-12:
        return False, dict(info, why=f"зазор меньше {gap:g}%")
    why = exch_gap_why(w.asset, st)
    if why:
        return False, dict(info, why=why)
    ask = book_stream.best_ask(token)
    if ask is None:
        return False, dict(info, why="у лидера нет продавцов (ask пуст)")
    if not book_stream.is_fresh(token, settings.LOCK_BOOK_MAX_AGE_MS):
        return False, dict(info, ask=float(ask), why="стакан не обновлялся")
    why = lag_why(token)
    if why:
        return False, dict(info, ask=float(ask), why=why)
    info["ask"] = float(ask)
    lo, hi = price_range("lock")
    if not lo - 1e-9 <= info["ask"] <= hi + 1e-9:
        return False, dict(info, why=f"цена лидера вне {lo:.2f}–{hi:.2f}")
    return True, info


def _lock_note(info: dict) -> str:
    return (f"формула Polymarket: страйк (средняя 60 с до старта) {info['k']:.8g}, прогноз итога {info['proj']:.8g}, "
            f"набрано {info['frac'] * 100:.0f}% средней, зазор {info['gap_pct']:.4f}%, запас до переворота "
            f"{info['flip_pct']:.4f}%")


def _attempt_base(w, info: dict, cap: float, usdc: float) -> dict:
    return dict(asset=w.asset, start_ts=w.start, side=info["side"], t_left=round(info["t_left"], 3),
                ask=info.get("ask"), cap=cap, usdc=usdc, k_twap=info["k"], f_twap=info["proj"],
                price_now=info["price_now"], gap_pct=round(info["gap_pct"], 6), flip_pct=round(info["flip_pct"], 6))


def _live_ready(w, now: float, p: str = "lock") -> bool:
    """Можно ли по этому окну реальную 🔒/🛡 (проверяется заранее, на подходе к участку входа: в момент сигнала — без
    запросов к базе)."""
    key = (p, w.asset, w.start)
    v = _live_ok.get(key)
    if v is None:
        v = bool(live(p) and live_blocked(now) is None
                 and not storage.trade_exists(p, w.asset, w.start, dry_run=False))
        if len(_live_ok) > 5000:
            _live_ok.clear()
        _live_ok[key] = v
    return v and live(p)


def _enter_lock(w, info: dict, now: float) -> int:
    """Сигнал 🔒: сначала — реальный ордер (если 🔴), запись тестовой ставки и проверка «держится ли цена» — следом,
    отдельной задачей (чтобы не задерживать ордер)."""
    key = ("lock", w.asset, w.start)
    _done[key] = True
    t_sig = time.monotonic()
    cap = round(price_range("lock")[1], 2)
    usdc = order_usdc("lock", cap)
    note = _lock_note(info)
    base = dict(ts=int(now), strategy="lock", asset=w.asset, tf="5m", start_ts=w.start, end_ts=w.end, slug=w.slug,
                side=info["side"], token_id=info["token"], t_left=round(info["t_left"], 2),
                price_now=info["price_now"], strike=round(info["k"], 8), dist_pct=round(info["gap_pct"], 5),
                dist_atr=None, mom_pct=None, ask=info["ask"])
    if _live_ready(w, now):
        _spawn(_lock_live(w, info, base, cap, usdc, t_sig, note))
    elif live("lock"):
        why = live_blocked(now)
        if why is None:
            why = ("по этому окну уже была реальная ставка" if storage.trade_exists("lock", w.asset, w.start, dry_run=False)
                   else "🔴 включили, когда окно уже подходило к концу — реальные со следующего окна")
        _live_note["lock"].update(why=why, ts=now)
    _spawn(_lock_dry_record(w, info, base, cap, usdc, now, note))
    return 1


async def _lock_dry_record(w, info: dict, base: dict, cap: float, usdc: float, now: float, note: str) -> None:
    """Тестовая ставка 🔒 по живому стакану + строка в lock_attempts + проверка, держится ли ask после сигнала."""
    price, spent = dry_fill(info["token"], cap, usdc)
    if price is not None and spent >= MIN_TRADE_USDC:
        storage.trade_log(**base, price=price, size_usdc=spent, shares=round(spent / price, 4),
                          fee_usdc=fee_for(w.asset, "5m", spent, price), dry_run=1, status="DRY", note=note[:300])
    else:
        _why["lock"]["мало объёма в стакане"] += 1
    att = storage.lock_attempt_log(ts=now, try_no=0, mode="dry", path="dry", strategy="lock",
                                   **_attempt_base(w, info, cap, usdc),
                                   filled_usdc=spent, filled_shares=round(spent / price, 4) if price else 0.0,
                                   fill_price=price, status="DRY" if price else "DRY_NOVOL")
    await _lock_dry_check(att, info["token"], time.monotonic() - (time.time() - now))


async def _lock_dry_check(att_id: int, token: str, t0: float | None = None) -> None:
    """Через 0.5 и 1 с после сигнала — ask лидера: держится ли цена (в реале хорошие цены исчезают за 1–2 с)."""
    t0 = time.monotonic() if t0 is None else t0
    for delay, field in zip(LOCK_CHECK_AFTER, ("ask_after_05", "ask_after_1")):
        await asyncio.sleep(max(0.0, delay - (time.monotonic() - t0)))
        ask = book_stream.best_ask(token)
        try:
            storage.lock_attempt_update(att_id, **{field: float(ask) if ask is not None else None})
        except Exception as exc:  # noqa: BLE001
            log.debug("lock check: %s", exc)


async def _lock_send(token: str, cap: float, want: float, meta: dict, force_normal: bool = False,
                     use_presign: bool | None = None):
    """Один реальный ордер FAK: готовый предподписанный, если есть, иначе обычный. → (ответ, отправлено $).
    meta["path"] — каким путём ушёл (presigned / normal) — заполняется до отправки, видно и при ошибке.
    use_presign — брать ли готовые ордера (по умолчанию LOCK_PRESIGN; 👣 передаёт FOLLOW_PRESIGN)."""
    from src import polymarket_client
    if polymarket_client.paused():                 # ⏸ биржа недавно отказала «на паузе» — не дёргаем её
        meta["path"] = "paused"
        raise polymarket_client.ExchangePaused(f"биржа на паузе: {polymarket_client.pause['reason']}")
    allowed = settings.LOCK_PRESIGN if use_presign is None else use_presign
    use = allowed and presign.status["enabled"] and not force_normal
    signed = presign.take(token, cap, want) if use else None
    if signed is not None:
        meta["path"] = "presigned"
        try:
            return await polymarket_client.post_signed(signed.order, "FAK"), signed.usdc
        except polymarket_client.PresignUnsupported as exc:
            presign.disable(str(exc))
            meta["path"] = "normal (нет отправки готового)"
    else:
        meta["path"] = "normal"
    tick = book_stream.tick_size(token)
    cap2 = polymarket_client.round_price_for_buy(cap, tick)
    resp = await polymarket_client.place_buy_order(token, cap2, want, tick, order_type="FAK")
    return resp, polymarket_client.buy_amount(want, cap2) or want


async def _lock_live(w, info: dict, base: dict, cap: float, usdc: float, t_sig: float, note: str) -> None:
    """Реальная покупка 🔒: до lock_tries попыток, пока лидер тот же, цена в диапазоне и участок входа не кончился.
    Каждая попытка — строка в lock_attempts (путь, задержка ответа биржи, от сигнала, исполнилось ли)."""
    from src import polymarket_client
    asset, token, side = w.asset, info["token"], info["side"]
    tries = max(1, int(_rs("lock_tries")))
    spent = shares = 0.0
    oids: list[str] = []
    status, last = "", ""
    paths: list[str] = []
    fill_lat = None
    cur = info
    n = 0
    force_normal = False
    for i in range(tries):
        if i:
            now_i = _clock()
            ok, again = eval_lock(w, now_i)
            if again.get("t_left", 0) < float(_rs("lock_to")) - 1e-9:
                last = last or "участок входа кончился"
                break
            if not ok or again.get("side") != side:
                last = again.get("why") or "сторона сменилась"
                break
            cur = again
        n += 1
        book_before = _book_now(token)                 # v3.3.10: стакан прямо перед ордером — для разбора отказов
        t0 = time.monotonic()
        resp, sent, exc, meta = None, usdc, None, {"path": ""}
        try:
            resp, sent = await _lock_send(token, cap, usdc, meta, force_normal)
        except Exception as e:  # noqa: BLE001
            exc = e
        path = meta["path"] or "?"
        lat = (time.monotonic() - t0) * 1000
        since = (time.monotonic() - t_sig) * 1000
        paths.append(path)
        row = dict(ts=_clock(), try_no=i + 1, mode="live", path=path, strategy="lock", latency_ms=round(lat, 1),
                   since_signal_ms=round(since, 1), **_attempt_base(w, cur, cap, sent), **book_before)
        if exc is not None:
            if polymarket_client.is_no_fill_error(exc):
                att = storage.lock_attempt_log(**row, status="NOFILL", error=f"{exc}"[:200], filled_usdc=0.0)
                _spawn(_nofill_probe(att, token, t0))
                last = f"не исполнился по ≤{cap:.2f}"
                await asyncio.sleep(LOCK_RETRY_SEC)
                continue
            if polymarket_client.is_pause_error(exc):        # ⏸ пауза биржи — не поломка предподписи
                storage.lock_attempt_log(**row, status="PAUSED", error=f"{exc}"[:200], filled_usdc=0.0)
                last = "⏸ биржа на паузе"
                await _pause_note(exc)
                break
            storage.lock_attempt_log(**row, status="ERROR", error=f"{exc}"[:200], filled_usdc=0.0)
            last = f"ошибка: {exc}"[:200]
            text = f"{exc}".lower()
            if path == "presigned" and "allowance" in text and not force_normal:
                force_normal = True                 # обычная отправка SDK сама выдаёт разрешение и повторяет
                continue
            if any(m in text for m in _MONEY_MARKERS):            # денег/разрешений нет — дальше бессмысленно
                await _notify_error("lock", asset, exc)
                break
            if path == "presigned":
                # готовый ордер биржа/SDK не приняли — предподпись выключаем, следующая попытка — обычной отправкой
                presign.disable(f"ошибка отправки готового ордера: {exc}")
                await asyncio.sleep(LOCK_RETRY_SEC)
                continue
            if polymarket_client.is_fatal_error(exc):
                await _notify_error("lock", asset, exc)
                break
            await asyncio.sleep(LOCK_RETRY_SEC)
            continue
        nf: dict = {}
        got = _parse_buy(resp, sent, cap, nf)
        if got is None:
            att = storage.lock_attempt_log(**row, status="NOFILL", error=nf.get("nofill"), filled_usdc=0.0)
            _spawn(_nofill_probe(att, token, t0))
            last = f"не исполнился по ≤{cap:.2f}"
            await asyncio.sleep(LOCK_RETRY_SEC)
            continue
        g_usdc, g_sh, oid, status = got
        storage.lock_attempt_log(**row, status=status or "matched", filled_usdc=g_usdc, filled_shares=round(g_sh, 4),
                                 fill_price=round(g_usdc / g_sh, 4) if g_sh else None)
        spent, shares, fill_lat = g_usdc, g_sh, (lat, since, cur, path)
        if oid:
            oids.append(oid)
        break                                    # одна покупка на окно
    await _presign_broke_note(t_sig)
    info_txt = f"путь {' → '.join(paths) or '—'}, попыток {n}"
    if spent <= 0:
        storage.trade_log(**base, price=None, size_usdc=0.0, shares=0.0, fee_usdc=0.0, dry_run=0,
                          status="SKIP_NOFILL", note=(info_txt + (f"; {last}" if last else "") + "; " + note)[:300])
        _live_note["lock"].update(why=last or "не исполнилось", ts=time.time())
        return
    lat, since, cur, fill_path = fill_lat
    price = round(spent / shares, 4) if shares > 0 else cap
    row = dict(base, ts=int(time.time()), t_left=round(cur["t_left"], 2), ask=cur.get("ask"))
    tid = storage.trade_log(**row, price=price, size_usdc=round(spent, 2), shares=round(shares, 4),
                            fee_usdc=fee_for(asset, "5m", spent, price), dry_run=0, status=status or "matched",
                            order_id=",".join(oids)[:500],
                            note=(f"{info_txt}, ответ биржи {lat:.0f} мс, от сигнала {since:.0f} мс; " + note)[:300])
    flip = await _flip_check("lock", w, tid, token, side, cur.get("ask"), spent, shares)
    _spawn(refresh_bank(force=True))
    await notify(f"✅ 🔒 Замок {asset.upper()}: {side} ${spent:.2f} по {price:.3f} за {cur['t_left']:.0f} с до конца "
                 f"(ответ биржи {lat:.0f} мс, {'готовый ордер' if fill_path == 'presigned' else 'обычная отправка'})")
    if flip:
        await notify(flip)


async def _flip_check(p: str, w, tid, token: str, side: str, sig_ask, spent: float, shares: float) -> str | None:
    """🛡 Переворот (src/flip_guard.py): купилось намного дешевле сигнала — сразу другая сторона (если ещё дешёвая)."""
    from src import flip_guard
    try:
        opp = w.down if token == w.up else w.up
        return await flip_guard.check(p, asset=w.asset, tf="5m", row_id=tid, token=token, opp=opp, side=side,
                                      sig_ask=sig_ask, spent=spent, shares=shares, end_ts=w.end)
    except Exception as exc:  # noqa: BLE001
        log.warning("🛡 переворот %s: %s", p, exc)
        return None


def _maybe_presign(w, now: float) -> None:
    """За LOCK_PRESIGN_LEAD_SEC до участка входа — подписать ордера по обоим токенам окна (только если 🔒 🔴 и LIVE)."""
    key = (w.asset, w.start)
    if key in _presign_started or not settings.LOCK_PRESIGN or not presign.status["enabled"]:
        return
    if not live("lock") or live_blocked(now) is not None:
        return
    _presign_started.add(key)
    if len(_presign_started) > 5000:
        _presign_started.clear()
        _presign_started.add(key)
    cap = round(price_range("lock")[1], 2)
    _spawn(_presign_job([w.up, w.down], cap, order_usdc("lock", cap), max(1, int(_rs("lock_tries"))), w.end))


def _maybe_warm(w, now: float) -> None:
    """За LOCK_WARM_SEC до участка входа — один лёгкий запрос к бирже раз в окно. С ключом — подписанный запрос
    баланса: он идёт тем же соединением, что и ордера (у SDK оно отдельное от публичного и живёт 30 с без запросов),
    так что к сигналу соединение (TCP, TLS, HTTP/2) уже открыто. Время ответа запоминаем — «связь с биржей»."""
    key = w.start
    if key in _warm_started or settings.LOCK_WARM_SEC <= 0:
        return
    _warm_started.add(key)
    if len(_warm_started) > 5000:
        _warm_started.clear()
        _warm_started.add(key)
    _spawn(_warm(w.up))


async def _warm(token: str) -> None:
    from src import polymarket_client
    t0 = time.monotonic()
    try:
        if settings.POLY_PRIVATE_KEY:
            await polymarket_client.get_usdc_balance()
        else:
            await polymarket_client.get_orderbook(token)
    except Exception as exc:  # noqa: BLE001 — разогрев необязателен
        log.debug("lock warm: %s", exc)
        return
    _ping_ms.append((time.monotonic() - t0) * 1000)
    del _ping_ms[:-50]


async def _presign_job(tokens: list, cap: float, want: float, n: int, end_ts: int) -> None:
    was = presign.status["enabled"]
    await presign.prepare(tokens, cap, want, n, end_ts)
    if was and not presign.status["enabled"]:
        await notify(f"⚠️ 🔒🛡⚡ Предподпись ордеров не работает: {presign.status['error']} — ордера пойдут обычной "
                     "отправкой (подпись в момент сигнала, медленнее).")


async def _presign_broke_note(t_sig: float) -> None:
    """Предподпись выключилась во время этой покупки — сказать (один раз: дальше статус уже «выключена»)."""
    if not presign.status["enabled"] and presign.status["disabled_at"] >= t_sig - 1 and not presign.status.get("told"):
        presign.status["told"] = True
        await notify(f"⚠️ 🔒🛡⚡ Предподпись ордеров не работает: {presign.status['error']} — дальше ордера идут обычной "
                     "отправкой (медленнее).")


def lock_tick(now: float | None = None) -> float:
    """Проверка 🔒 по всем его монетам. Возвращает, через сколько секунд проверить снова: на участке входа — каждые
    LOCK_POLL_MS мс, иначе — к началу участка (но не реже раза в секунду)."""
    now = time.time() if now is None else now
    if not on("lock"):
        return 1.0
    hi, lo = float(_rs("lock_from")), float(_rs("lock_to"))
    poll = max(0.02, settings.LOCK_POLL_MS / 1000.0)
    nxt = 1.0
    zone: set = set()
    for asset in coins("lock"):
        w = windows.current(asset, now)
        if w is None:
            continue
        t_left = w.end - now
        key = ("lock", asset, w.start)
        lead = max(settings.LOCK_PRESIGN_LEAD_SEC, settings.LOCK_WARM_SEC)
        if lo - 1e-9 <= t_left <= hi + lead:
            if t_left > hi + 1e-9 and not _check_done(key):
                _live_ready(w, now)                  # заранее: в момент сигнала — без запросов к базе
            if t_left <= hi + settings.LOCK_PRESIGN_LEAD_SEC:
                _maybe_presign(w, now)
            if hi + 1e-9 < t_left <= hi + settings.LOCK_WARM_SEC:
                _maybe_warm(w, now)
        if t_left > hi + 1e-9:
            nxt = min(nxt, max(poll, t_left - hi))
            continue
        if _check_done(key):
            continue
        if t_left < lo - 1e-9:
            _passed(key)
            continue
        ok, info = eval_lock(w, now)
        if ok:
            _enter_lock(w, info, now)
        else:
            _why_last[key] = info["why"]
            zone.update((w.up, w.down))
        nxt = min(nxt, poll)
    _set_zone("lock", zone)
    return nxt


def _set_zone(part: str, tokens: set) -> None:
    """Токены окон на участке входа 🔒, 🛡, ⚡ и 🏃: изменение их стакана будит быстрый цикл."""
    _zone_parts[part] = set(tokens)
    _zone_tokens.clear()
    for s in _zone_parts.values():
        _zone_tokens.update(s)


def _on_book(token: str, _recv_ms=None, _server_ms=None) -> None:
    """Слушатель стакана: изменился стакан окна на участке входа 🔒/🛡 — проверить условие сразу, не дожидаясь опроса."""
    ev = _wake["event"]
    if ev is not None and token in _zone_tokens:
        ev.set()


_fast_warm = {p: 0.0 for p in FAST}


def _fast_prep(p: str, w, t_left: float, hi: float, now: float) -> None:
    """Перед участком входа ⚡/🏃 и на нём (только если стратегия 🔴 и LIVE): заранее узнать, можно ли реальную (в момент
    сигнала — без запросов к базе), подписать ордера (при 🏃 Догоне потолок известен заранее) и держать соединение с
    биржей тёплым (без запросов оно живёт ~30 с, а участки ⚡ и 🏃 — 60–160 с)."""
    if not live(p) or not live_coin_ok(p, w.asset) or not _live_ready(w, now, p):
        return
    cfg = _fast_cfg(p)
    key = (p, w.asset, w.start)
    if cfg["presign"] and chase_on(p) and presign.status["enabled"] and key not in _presign_started \
            and t_left <= hi + cfg["lead"] + 1e-9:
        _presign_started.add(key)
        if len(_presign_started) > 5000:
            _presign_started.clear()
            _presign_started.add(key)
        cap = round(live_cap(p), 2)
        n = max(1, int(cfg["presign_n"]))
        if p in MARGIN:     # 🧮/🪂: сумму запоминаем на всё окно — при ставке в % банка она успевает чуть измениться, и готовый
            from src import zapas                                              # ордер не подошёл бы
            usdc = zapas.freeze(p, w.asset, w.start, cap)
            n *= max(1, sum(1 for q in zapas.BETS if on(q) and live(q) and live_coin_ok(q, w.asset)
                            and zapas.frozen(q, w.asset, w.start, cap) == usdc))    # пул общий, если сумма и потолок те же
            _spawn(_presign_job([w.up, w.down], cap, usdc, n, w.end))
            return _keep_warm(p, w, t_left, hi, now)
        if p in CHASE:      # 🏃 и 🏃-2 в реале по одной монете берут готовые ордера из общего пула (токен, потолок и сумма
            n *= max(1, sum(1 for q in CHASE if on(q) and live(q) and live_coin_ok(q, w.asset)))   # те же) — каждой свои
        _spawn(_presign_job([w.up, w.down], cap, order_usdc(p, cap), n, w.end))
    _keep_warm(p, w, t_left, hi, now)


def _keep_warm(p: str, w, t_left: float, hi: float, now: float) -> None:
    every = _fast_cfg(p)["warm_every"]
    if every > 0 and t_left <= hi + settings.LOCK_WARM_SEC + 1e-9 and now - _fast_warm.get(p, 0.0) >= every:
        _fast_warm[p] = now
        _spawn(_warm(w.up))


def _imp_prep(w, t_left: float, hi: float, now: float) -> None:
    _fast_prep("imp", w, t_left, hi, now)


def imp_tick(now: float | None = None) -> float:
    """⚡ в быстром цикле (v3.3.6): на участке входа — каждые IMP_POLL_MS мс и по каждому изменению стакана его окон (было —
    раз в секунду: за секунду цена успевала уйти). Перед участком — подготовка реала (_imp_prep). Возвращает, через
    сколько секунд проверить снова. Медленный tick() тоже проверяет ⚡ — второй вход в то же окно невозможен (_done)."""
    now = time.time() if now is None else now
    if not on("imp"):
        _set_zone("imp", set())
        return 1.0
    hi, lo = float(_rs("imp_from")), float(_rs("imp_to"))
    poll = max(0.02, settings.IMP_POLL_MS / 1000.0)
    lead = max(settings.IMP_PRESIGN_LEAD_SEC, settings.LOCK_WARM_SEC)
    nxt = 1.0
    zone: set = set()
    for asset in coins("imp"):
        w = windows.current(asset, now)
        if w is None:
            continue
        key = ("imp", asset, w.start)
        t_left = w.end - now
        if t_left > hi + 1e-9:
            if t_left <= hi + lead and not _check_done(key):
                _imp_prep(w, t_left, hi, now)
            nxt = min(nxt, max(poll, t_left - hi))
            continue
        if t_left < lo - 1e-9 or _check_done(key):
            continue
        _imp_prep(w, t_left, hi, now)
        ok, info = eval_imp(w, now)
        if ok:
            _enter("imp", asset, "5m", w.start, w.end, w.slug, info, now)
        else:
            _why_last[key] = info["why"]
            zone.update((w.up, w.down))
        nxt = min(nxt, poll)
    _set_zone("imp", zone)
    return nxt


def ethc_tick(now: float | None = None) -> float:
    """🏃, 🏃-2 и 🏃-3 в быстром цикле (v3.3.7, v3.3.10, v3.3.14): на участке входа — каждые ETHC_POLL_MS мс и по каждому
    изменению стакана (было — раз в секунду, а цена после сигнала убегает за 2–4 с), у 🏃-3 ещё и по изменению цены
    Binance. Каждая — со своими настройками и своей «одной ставкой на окно»; отрыв у 🏃 и 🏃-2 считается по общей истории
    (_ethc_ref — точка на тик одна), у 🏃-3 — по своей."""
    now = time.time() if now is None else now
    return min(_chase_tick(p, now) for p in CHASE)


def _chase_tick(p: str, now: float) -> float:
    """За 5 с до участка — только запоминать отрыв (как в tick()), ещё раньше — подготовка реала. Пересечение — против
    отрыва ~1 с назад. Медленный tick() тоже проверяет — второй вход в то же окно невозможен (_done)."""
    quick = p in QUICK
    if not on(p):
        _set_zone(p, set())
        if quick:
            _quick_zone.clear()
        return 1.0
    cfg = _fast_cfg(p)
    poll = max(0.02, cfg["poll_ms"] / 1000.0)
    lead = max(cfg["lead"], settings.LOCK_WARM_SEC, 5)
    nxt = 1.0
    zone: set = set()
    px_zone: set = set()
    for asset in coins(p):
        hi, lo = chase_win(p, asset)
        w = windows.current(asset, now)
        if w is None:
            continue
        key = (p, asset, w.start)
        t_left = w.end - now
        if t_left > hi + lead + 1e-9:
            nxt = min(nxt, max(poll, t_left - hi - lead))
            continue
        if t_left < lo - 1e-9 or _check_done(key):
            continue
        _fast_prep(p, w, t_left, hi, now)
        if t_left > hi + 1e-9:
            if t_left <= hi + 5 + 1e-9:
                eval_ethc(w, now, track_only=True, p=p)              # чуть до участка — только запомнить отрыв
                px_zone.add(asset)
                nxt = min(nxt, poll)
            else:
                nxt = min(nxt, max(poll, t_left - hi - 5))
            continue
        ok, info = eval_ethc(w, now, p=p)
        if ok:
            _enter(p, asset, "5m", w.start, w.end, w.slug, info, now)
        else:
            _why_last[key] = info["why"]
            zone.update((w.up, w.down))
            px_zone.add(asset)
        nxt = min(nxt, poll)
    _set_zone(p, zone)
    if quick:
        _quick_zone.clear()
        _quick_zone.update(px_zone)
    return nxt


QUICK_WAKE_PCT = 0.002         # 🏃-3: цена Binance сдвинулась на столько % — проверить сразу (порог входа — 0.04%)


def _on_quick_price(src: str, mid: float) -> None:
    """Слушатель цен Binance (src/fastfeed.py): монета на участке входа 🏃-3, 🧮 или 🪂 и цена сдвинулась — не ждать опроса."""
    from src import fastfeed
    for asset in (*_quick_zone, *_zap_zone):
        if fastfeed.SPOT.get(asset) != src:
            continue
        ref = _quick_px.get(asset)
        if ref is None or abs(mid / ref - 1) * 100 >= QUICK_WAKE_PCT:
            _quick_px[asset] = mid
            ev = _wake["event"]
            if ev is not None:
                ev.set()


def ethc_lines(since_ts: float = 0, until_ts: float | None = None, p: str = "ethc") -> list[str]:
    """Сводка сигналов и реальных ордеров 🏃 / 🏃-2 (v3.3.7) — как у ⚡; у 🏃-3 сигналы — по-своему (quick_lines)."""
    if p in QUICK:
        return quick_lines(since_ts, until_ts, p) + _attempt_lines(p, since_ts, until_ts, dry=False)
    return _attempt_lines(p, since_ts, until_ts)


def imp_lines(since_ts: float = 0, until_ts: float | None = None) -> list[str]:
    """Сводка сигналов и реальных ордеров ⚡: держится ли цена ≤ потолка реала через 0.5 и 1 с после сигнала, сколько
    реальных купилось, задержки (v3.3.6)."""
    return _attempt_lines("imp", since_ts, until_ts)


FAST_MIN_GAP_SEC = 0.02


async def _lock_loop() -> None:
    """Быстрый цикл 🔒 Замка, 🛡 Сейфа, ⚡ Импульса и 🏃 Погони ETH: на участке входа — по каждому изменению стакана и
    не реже LOCK_POLL_MS / IMP_POLL_MS / ETHC_POLL_MS мс."""
    from src import fastfeed, zapas
    ev = asyncio.Event()
    _wake["event"] = ev
    book_stream.add_listener(_on_book)
    fastfeed.add_listener(_on_quick_price)
    last_trim = 0.0
    last_run = 0.0
    while True:
        gap = time.monotonic() - last_run
        if gap < FAST_MIN_GAP_SEC:            # v3.3.10: стакан меняется сотни раз в секунду — не чаще раза в 20 мс,
            await asyncio.sleep(FAST_MIN_GAP_SEC - gap)   # чтобы чтение ленты успевало (она и так опаздывала)
        last_run = time.monotonic()
        delay = 1.0
        now = time.time()
        for fn in (lock_tick, safe_tick, imp_tick, ethc_tick, zapas.tick):      # 🧮/🪂 не спешат — последними
            try:
                delay = min(delay, fn(now))
            except Exception as exc:  # noqa: BLE001
                log.warning("%s.%s: %s", fn.__module__, fn.__name__, exc)
        try:
            if now - last_trim >= 60:
                last_trim = now
                presign.trim(now)
        except Exception as exc:  # noqa: BLE001
            log.warning("presign trim: %s", exc)
        try:
            await asyncio.wait_for(ev.wait(), timeout=delay)
        except asyncio.TimeoutError:
            pass
        ev.clear()


def _median(xs: list) -> float | None:
    xs = sorted(x for x in xs if x is not None)
    return xs[len(xs) // 2] if xs else None


def lock_lines(since_ts: float = 0, until_ts: float | None = None) -> list[str]:
    """Сводка попыток 🔒: тест — держится ли цена после сигнала; реальные — исполнилось ли, задержки."""
    return _attempt_lines("lock", since_ts, until_ts)


def _attempt_lines(p: str, since_ts: float = 0, until_ts: float | None = None, dry: bool = True) -> list[str]:
    out = []
    dry = storage.lock_attempts(since_ts, "dry", until_ts, strategy=p) if dry else []
    if dry:
        cap_of = {r["id"]: r["cap"] for r in dry}
        def held(field):
            xs = [r for r in dry if r[field] is not None or r["ts"] < time.time() - 5]
            ok = sum(1 for r in xs if r[field] is not None and r[field] <= (cap_of[r["id"]] or 0.99) + 1e-9)
            return ok, len(xs)
        a05, n05 = held("ask_after_05")
        a1, n1 = held("ask_after_1")
        out.append(f"Сигналов (тест): {len(dry)}; цена лидера ≤потолка держалась через 0.5 с — "
                   f"{a05}/{n05}" + (f" ({a05 / n05 * 100:.0f}%)" if n05 else "") + f", через 1 с — {a1}/{n1}"
                   + (f" ({a1 / n1 * 100:.0f}%)" if n1 else ""))
    ping = _median(_ping_ms)
    if ping is not None and until_ts is None:
        out.append(f"Связь с биржей: запрос перед участком входа ~{ping:.0f} мс (медиана из {len(_ping_ms)})")
    real = storage.lock_attempts(since_ts, "live", until_ts, strategy=p)
    if real:
        filled = [r for r in real if (r["filled_usdc"] or 0) > 0]
        windows_n = len({(r["asset"], r["start_ts"]) for r in real})
        win_filled = len({(r["asset"], r["start_ts"]) for r in filled})
        lat = _median([r["latency_ms"] for r in real])
        since = _median([r["since_signal_ms"] for r in real])
        paths = Counter(r["path"] for r in real)
        out.append(f"Реальные попытки: {len(real)} в {windows_n} окнах, купилось в {win_filled} "
                   f"({win_filled / windows_n * 100:.0f}% окон)" + (f"; ответ биржи медиана {lat:.0f} мс" if lat else "")
                   + (f", от сигнала {since:.0f} мс" if since else "") + "; " + ", ".join(f"{k} {v}" for k, v in paths.items()))
        d = nofill_diag(real)
        if d:
            out.append(d)
    return out


def _first_ask(txt) -> float | None:
    """«0.57×169 0.58×40» → 0.57; пусто/ошибка → None."""
    try:
        return float(str(txt).split()[0].split("×")[0])
    except (ValueError, IndexError, AttributeError):
        return None


def nofill_diag(rows: list[dict]) -> str | None:
    """Разбор «не исполнился» (v3.3.10): у скольких отказов в нашем стакане перед ордером была цена ≤ потолка, у скольких
    она осталась и в стакане биржи по REST после отказа, у скольких рядом были сделки других; на сколько мс наш стакан
    отстаёт от отметок биржи (медиана)."""
    nof = [r for r in rows if r.get("status") == "NOFILL"]
    if not nof:
        return None
    def ok(txt, cap):
        a = _first_ask(txt)
        return a is not None and cap is not None and a <= cap + 1e-9
    ours = sum(1 for r in nof if ok(r.get("asks3") or r.get("ask_send"), r.get("cap")))
    probed = [r for r in nof if r.get("rest_asks3")]
    rest_ok = sum(1 for r in probed if ok(r.get("rest_asks3"), r.get("cap")))
    traded = sum(1 for r in probed if str(r.get("trades_near") or "0") not in ("0", ""))
    lag = _median([r.get("feed_lag_ms") for r in rows])
    txt = f"Не исполнились: {len(nof)}; в нашем стакане цена ≤потолка была у {ours}"
    if probed:
        txt += f"; по стакану биржи (REST) после отказа она была у {rest_ok} из {len(probed)}, сделки других рядом — у {traded}"
    if lag is not None:
        txt += f"; наш стакан отстаёт от отметок биржи ~{lag:.0f} мс"
    return txt


# ------------------------------------------------------------- 🛡 Сейф ----

SAFE_SIG_SPAN = 60.0          # σ — по приращениям Chainlink за последние 60 с…
SAFE_SIG_STEP = 2.0           # …шагом 2 с (как в архиве, на котором подбирали пороги)
SAFE_SIG_FLOOR = 2e-6         # σ не меньше 2e-6 цены на √с (совсем тихий рынок — не делим почти на ноль)
SAFE_HIST_MAX_GAP = 10.0      # дыра в ценах Chainlink дольше — σ не считаем (не гадаем)
SAFE_RETRY_SEC = 0.25         # пауза после ордера
SAFE_WATCH_SEC = 0.1          # не исполнилось — как часто проверять, выполнено ли условие снова


def safe_sigma(asset: str, now: float, price: float | None = None) -> float | None:
    """σ цены Chainlink на √секунду: стандартное отклонение 2-секундных приращений за последние 60 с (ровно как на
    архиве: цена на каждые 2 с — последняя точка не позже этого момента). None — цен за минуту нет, они устарели или в
    них дыра дольше SAFE_HIST_MAX_GAP."""
    a = now - SAFE_SIG_SPAN
    ts, vs = chainlink_feed.points(asset, a - SAFE_HIST_MAX_GAP, now)
    if len(ts) < 2 or ts[0] > a + SAFE_HIST_MAX_GAP or now - ts[-1] > SAFE_HIST_MAX_GAP:
        return None
    for k in range(1, len(ts)):
        if ts[k] > a and ts[k] - ts[k - 1] > SAFE_HIST_MAX_GAP:
            return None
    n = int(round(SAFE_SIG_SPAN / SAFE_SIG_STEP))
    vals, j = [], 0
    for i in range(n + 1):
        g = a + i * SAFE_SIG_STEP
        while j + 1 < len(ts) and ts[j + 1] <= g + 1e-9:
            j += 1
        vals.append(float(vs[j]))
    d = [vals[i] - vals[i - 1] for i in range(1, len(vals))]
    mean = sum(d) / len(d)
    var = max(0.0, sum(x * x for x in d) / len(d) - mean * mean)
    ref = abs(price if price else vals[-1])
    return max(math.sqrt(var / SAFE_SIG_STEP), ref * SAFE_SIG_FLOOR)


def safe_stdf(sig: float, t_left: float) -> float:
    """Разброс итоговой средней (Polymarket: средняя Chainlink за последние 60 с окна) на оставшееся время, в $: до
    начала средней — путь до неё плюс 60/3 с; внутри — только недобранная часть (её вес t/60)."""
    if t_left >= 60:
        return sig * math.sqrt(max(t_left - 40.0, 1.0))
    t = max(t_left, 0.0)
    return max(sig * (t / 60.0) * math.sqrt(max(t, 1.0) / 3.0), 1e-12)


def safe_hi(asset: str) -> float:
    """С какого времени до конца окна монета может входить: самый дальний порог (у монет не из safe_long — не дальше
    SAFE_SHORT_SEC)."""
    top = max((sec for sec, _z in runtime_state.zrules()), default=0)
    return float(top if asset in runtime_state.long_coins() else min(top, settings.SAFE_SHORT_SEC))


def safe_zreq(asset: str, t_left: float) -> float | None:
    """Какой запас Z нужен за t_left с до конца (None — сюда не входим). Порог «N:Z» действует на [предыдущий N, N):
    ровно на границе — уже следующий, более строгий (так считал архив: за 10 с — Z≥4, за 20 с — Z≥12); последний
    порог — включая свой N."""
    if t_left < float(_rs("safe_to")) - 1e-9 or t_left > safe_hi(asset) + 1e-9:
        return None
    rules = runtime_state.zrules()
    for k, (sec, z) in enumerate(rules):
        if t_left < sec - 1e-9 or (k == len(rules) - 1 and t_left <= sec + 1e-9):
            return z
    return None


def safe_z_fast(asset: str, st: dict, sig: float, t_left: float, now: float) -> float | None:
    """Запас Z в нашу сторону, если вместо последней цены Chainlink взять текущую цену бирж (Binance + Coinbase в шкале
    Chainlink — они опережают его на 1–2 с). None — быстрых цен нет (не BTC или поток молчит)."""
    from src import follow_guard
    est = follow_guard.fast_now(asset, now)
    if est is None:
        return None
    proj = est if not st.get("frac") else st["frac"] * st["part"] + (1 - st["frac"]) * est
    margin = (proj - st["k"]) if st["side"] == "UP" else (st["k"] - proj)
    return margin / safe_stdf(sig, t_left)


def eval_safe(w, now: float) -> tuple[bool, dict]:
    """🛡 Сейф: (входим?, подробности). w — текущее окно 5m."""
    info = {"t_left": w.end - now}
    zreq = safe_zreq(w.asset, info["t_left"])
    if zreq is None:
        return False, dict(info, why="вне участка входа")
    st, why = lock_state(w.asset, w.start, w.end, now)
    if st is None:
        return False, dict(info, why=why)
    token = w.up if st["side"] == "UP" else w.down
    info.update(st, token=token, strike=st["k"], dist_pct=st["gap_pct"], zreq=zreq)
    sig = safe_sigma(w.asset, now, st["price_now"])
    if sig is None:
        return False, dict(info, why="нет цен за последнюю минуту")
    z = abs(st["proj"] - st["k"]) / safe_stdf(sig, info["t_left"])
    info.update(sig=sig, z=z)
    if z < zreq - 1e-9:
        return False, dict(info, why="запас Z ниже порога")
    why = exch_gap_why(w.asset, st)
    if why:
        return False, dict(info, why=why)
    ask = book_stream.best_ask(token)
    if ask is None:
        return False, dict(info, why="у лидера нет продавцов (ask пуст)")
    if not book_stream.is_fresh(token, settings.LOCK_BOOK_MAX_AGE_MS):
        return False, dict(info, ask=float(ask), why="стакан не обновлялся")
    why = lag_why(token)
    if why:
        return False, dict(info, ask=float(ask), why=why)
    info["ask"] = float(ask)
    lo, hi = price_range("safe")
    if info["ask"] > hi + 1e-9:
        return False, dict(info, why=f"цена лидера выше {hi:.2f}")
    if info["ask"] < lo - 1e-9:
        return False, dict(info, why=f"цена лидера ниже {lo:.2f}")
    if _rs("safe_fast"):
        zf = safe_z_fast(w.asset, st, sig, info["t_left"], now)
        info["z_fast"] = zf
        if zf is not None and zf < zreq - 1e-9:
            return False, dict(info, why="по быстрым ценам бирж запас ниже порога")
    return True, info


def _safe_note(info: dict) -> str:
    zf = info.get("z_fast")
    return (f"формула Polymarket: страйк (средняя 60 с до старта) {info['k']:.8g}, прогноз итога {info['proj']:.8g}, "
            f"набрано {info['frac'] * 100:.0f}% средней; запас Z {info['z']:.2f} (нужно ≥{info['zreq']:g}), "
            f"σ {info['sig']:.4g}/√с" + (f", по биржам Z {zf:.2f}" if zf is not None else ""))


def _safe_attempt_base(w, info: dict, cap: float, usdc: float) -> dict:
    zf = info.get("z_fast")
    return dict(_attempt_base(w, info, cap, usdc), strategy="safe", z=round(info["z"], 3),
                z_fast=round(zf, 3) if zf is not None else None)


def _safe_prep(w, t_left: float, hi: float, now: float) -> None:
    """На подходе к участку и на нём (только если 🛡 🔴 и LIVE): заранее узнать, можно ли реальную (в момент сигнала —
    без запросов к базе), подписать ордера и держать соединение с биржей тёплым (оно живёт 30 с без запросов)."""
    if not live("safe") or not _live_ready(w, now, "safe"):
        return
    key = ("safe", w.asset, w.start)
    if settings.SAFE_PRESIGN and presign.status["enabled"] and key not in _presign_started \
            and t_left <= hi + settings.SAFE_PRESIGN_LEAD_SEC + 1e-9:
        _presign_started.add(key)
        if len(_presign_started) > 5000:
            _presign_started.clear()
            _presign_started.add(key)
        cap = round(price_range("safe")[1], 2)
        _spawn(_presign_job([w.up, w.down], cap, order_usdc("safe", cap), max(1, int(_rs("safe_tries"))), w.end))
    every = settings.SAFE_WARM_EVERY_SEC
    if every > 0 and t_left <= hi + settings.LOCK_WARM_SEC + 1e-9 and now - _safe_warm["ts"] >= every:
        _safe_warm["ts"] = now
        _spawn(_warm(w.up))


def safe_tick(now: float | None = None) -> float:
    """Проверка 🛡 по всем его монетам. Возвращает, через сколько секунд проверить снова: на участке входа — каждые
    LOCK_POLL_MS мс (и по каждому изменению стакана), иначе — к началу участка (но не реже раза в секунду)."""
    now = time.time() if now is None else now
    if not on("safe"):
        _set_zone("safe", set())
        return 1.0
    lo = float(_rs("safe_to"))
    poll = max(0.02, settings.LOCK_POLL_MS / 1000.0)
    lead = max(settings.SAFE_PRESIGN_LEAD_SEC, settings.LOCK_WARM_SEC)
    nxt = 1.0
    zone: set = set()
    for asset in coins("safe"):
        w = windows.current(asset, now)
        if w is None:
            continue
        hi = safe_hi(asset)
        if hi < lo:
            continue
        t_left = w.end - now
        key = ("safe", asset, w.start)
        if lo - 1e-9 <= t_left <= hi + lead and not _check_done(key):
            _safe_prep(w, t_left, hi, now)
        if t_left > hi + 1e-9:
            nxt = min(nxt, max(poll, t_left - hi))
            continue
        if _check_done(key):
            continue
        if t_left < lo - 1e-9:
            _passed(key)
            continue
        ok, info = eval_safe(w, now)
        if ok:
            _enter_safe(w, info, now)
        else:
            _why_last[key] = info["why"]
            zone.update((w.up, w.down))
        nxt = min(nxt, poll)
    _set_zone("safe", zone)
    return nxt


def _enter_safe(w, info: dict, now: float) -> int:
    """Сигнал 🛡: реальная покупка (если 🔴) — сразу отдельной задачей; тестовая ставка и строка попытки — следом."""
    key = ("safe", w.asset, w.start)
    _done[key] = True
    t_sig = time.monotonic()
    cap = round(price_range("safe")[1], 2)
    usdc = order_usdc("safe", cap)
    note = _safe_note(info)
    base = dict(ts=int(now), strategy="safe", asset=w.asset, tf="5m", start_ts=w.start, end_ts=w.end, slug=w.slug,
                side=info["side"], token_id=info["token"], t_left=round(info["t_left"], 2),
                price_now=info["price_now"], strike=round(info["k"], 8), dist_pct=round(info["gap_pct"], 5),
                dist_atr=None, mom_pct=None, ask=info["ask"], z=round(info["z"], 3))
    if _live_ready(w, now, "safe"):
        _spawn(_safe_live(w, info, base, cap, usdc, t_sig, note))
    elif live("safe"):
        why = live_blocked(now)
        if why is None:
            why = ("по этому окну уже была реальная ставка" if storage.trade_exists("safe", w.asset, w.start, dry_run=False)
                   else "🔴 включили, когда окно уже подходило к концу — реальные со следующего окна")
        _live_note["safe"].update(why=why, ts=now)
    _spawn(_safe_dry_record(w, info, base, cap, usdc, now, note))
    return 1


async def _safe_dry_record(w, info: dict, base: dict, cap: float, usdc: float, now: float, note: str) -> None:
    """Тестовая ставка 🛡 по живому стакану + строка в lock_attempts + проверка, держится ли ask после сигнала."""
    price, spent = dry_fill(info["token"], cap, usdc)
    if price is not None and spent >= MIN_TRADE_USDC:
        storage.trade_log(**base, price=price, size_usdc=spent, shares=round(spent / price, 4),
                          fee_usdc=fee_for(w.asset, "5m", spent, price), dry_run=1, status="DRY", note=note[:300])
    else:
        _why["safe"]["мало объёма в стакане"] += 1
    att = storage.lock_attempt_log(ts=now, try_no=0, mode="dry", path="dry", **_safe_attempt_base(w, info, cap, usdc),
                                   filled_usdc=spent, filled_shares=round(spent / price, 4) if price else 0.0,
                                   fill_price=price, status="DRY" if price else "DRY_NOVOL")
    await _lock_dry_check(att, info["token"], time.monotonic() - (time.time() - now))


async def _safe_wait(w, side: str, deadline: float) -> tuple[dict | None, str]:
    """После ордера, который не исполнился (или исполнился частично): ждать, пока условие 🛡 снова выполнится, но не
    дольше конца участка входа. → (подробности, "") или (None, почему перестали ждать)."""
    last = ""
    while time.monotonic() <= deadline:
        ok, again = eval_safe(w, _clock())
        if again.get("why") == "вне участка входа":
            return None, last or "участок входа кончился"
        if again.get("side") and again["side"] != side:
            return None, "лидер сменился"
        if ok:
            return again, ""
        last = again.get("why") or last
        await asyncio.sleep(SAFE_WATCH_SEC)
    return None, last or "участок входа кончился"


async def _safe_live(w, info: dict, base: dict, cap: float, usdc: float, t_sig: float, note: str) -> None:
    """Реальная покупка 🛡: первый ордер — сразу (готовый, если подписан заранее); не исполнилось или исполнилось
    частично — ждём, пока условие снова выполнится, и шлём ещё (до safe_tries ордеров за окно, до конца участка).
    Каждый ордер — строка в lock_attempts (strategy = safe)."""
    from src import polymarket_client
    asset, token, side = w.asset, info["token"], info["side"]
    tries = max(1, int(_rs("safe_tries")))
    deadline = time.monotonic() + max(0.0, info["t_left"] - float(_rs("safe_to"))) + 0.5
    spent = shares = 0.0
    oids: list[str] = []
    paths: list[str] = []
    status, last = "", ""
    first = None
    cur = info
    n = 0
    force_normal = False
    min_order = max(1.0, round(MIN_ORDER_SHARES * cap + 0.01, 2))
    while n < tries:
        if n:
            await asyncio.sleep(SAFE_RETRY_SEC)
            again, why = await _safe_wait(w, side, deadline)
            if again is None:
                last = why if not spent else last
                break
            cur = again
        want = round(usdc - spent, 2)
        if want < min_order:
            break
        n += 1
        book_before = _book_now(token)                 # v3.3.10: стакан прямо перед ордером — для разбора отказов
        t0 = time.monotonic()
        resp, sent, exc, meta = None, want, None, {"path": ""}
        try:
            resp, sent = await _lock_send(token, cap, want, meta, force_normal, use_presign=settings.SAFE_PRESIGN)
        except Exception as e:  # noqa: BLE001
            exc = e
        path = meta["path"] or "?"
        lat = (time.monotonic() - t0) * 1000
        since = (time.monotonic() - t_sig) * 1000
        paths.append(path)
        row = dict(ts=_clock(), try_no=n, mode="live", path=path, latency_ms=round(lat, 1),
                   since_signal_ms=round(since, 1), **_safe_attempt_base(w, cur, cap, sent), **book_before)
        if exc is not None:
            if polymarket_client.is_no_fill_error(exc):
                att = storage.lock_attempt_log(**row, status="NOFILL", error=f"{exc}"[:200], filled_usdc=0.0)
                _spawn(_nofill_probe(att, token, t0))
                last = f"не исполнился по ≤{cap:.2f}"
                continue
            if polymarket_client.is_pause_error(exc):        # ⏸ пауза биржи — не поломка предподписи
                storage.lock_attempt_log(**row, status="PAUSED", error=f"{exc}"[:200], filled_usdc=0.0)
                last = "⏸ биржа на паузе"
                await _pause_note(exc)
                break
            storage.lock_attempt_log(**row, status="ERROR", error=f"{exc}"[:200], filled_usdc=0.0)
            last = f"ошибка: {exc}"[:200]
            text = f"{exc}".lower()
            if path == "presigned" and "allowance" in text and not force_normal:
                force_normal = True                 # обычная отправка SDK сама выдаёт разрешение и повторяет
                continue
            if any(m in text for m in _MONEY_MARKERS):            # денег/разрешений нет — дальше бессмысленно
                await _notify_error("safe", asset, exc)
                break
            if path == "presigned":
                presign.disable(f"ошибка отправки готового ордера: {exc}")
                continue
            if polymarket_client.is_fatal_error(exc):
                await _notify_error("safe", asset, exc)
                break
            continue
        nf: dict = {}
        got = _parse_buy(resp, sent, cap, nf)
        if got is None:
            att = storage.lock_attempt_log(**row, status="NOFILL", error=nf.get("nofill"), filled_usdc=0.0)
            _spawn(_nofill_probe(att, token, t0))
            last = f"не исполнился по ≤{cap:.2f}"
            continue
        g_usdc, g_sh, oid, status = got
        storage.lock_attempt_log(**row, status=status or "matched", filled_usdc=g_usdc, filled_shares=round(g_sh, 4),
                                 fill_price=round(g_usdc / g_sh, 4) if g_sh else None)
        spent += g_usdc
        shares += g_sh
        if first is None:
            first = (lat, since, cur, path)
        if oid:
            oids.append(oid)
        if usdc - spent < min_order:
            break
    await _presign_broke_note(t_sig)
    info_txt = f"путь {' → '.join(paths) or '—'}, ордеров {n}"
    if spent <= 0:
        storage.trade_log(**base, price=None, size_usdc=0.0, shares=0.0, fee_usdc=0.0, dry_run=0,
                          status="SKIP_NOFILL", note=(info_txt + (f"; {last}" if last else "") + "; " + note)[:300])
        _live_note["safe"].update(why=last or "не исполнилось", ts=time.time())
        return
    lat, since, c0, fill_path = first
    price = round(spent / shares, 4) if shares > 0 else cap
    row = dict(base, ts=int(time.time()), t_left=round(c0["t_left"], 2), ask=c0.get("ask"), z=round(c0["z"], 3))
    part = f"; куплено ${spent:.2f} из ${usdc:.2f} ({last})" if usdc - spent >= min_order and last else ""
    tid = storage.trade_log(**row, price=price, size_usdc=round(spent, 2), shares=round(shares, 4),
                            fee_usdc=fee_for(asset, "5m", spent, price), dry_run=0, status=status or "matched",
                            order_id=",".join(oids)[:500],
                            note=(f"{info_txt}, ответ биржи {lat:.0f} мс, от сигнала {since:.0f} мс{part}; " + note)[:300])
    flip = await _flip_check("safe", w, tid, token, side, c0.get("ask"), spent, shares)
    _spawn(refresh_bank(force=True))
    await notify(f"✅ 🛡 Сейф {asset.upper()}: {side} ${spent:.2f} по {price:.3f} за {c0['t_left']:.0f} с до конца, "
                 f"запас Z {c0['z']:.1f} (ответ биржи {lat:.0f} мс, "
                 f"{'готовый ордер' if fill_path == 'presigned' else 'обычная отправка'})")
    if flip:
        await notify(flip)


def safe_lines(since_ts: float = 0, until_ts: float | None = None) -> list[str]:
    """Сводка 🛡: попытки (как у 🔒), запас Z на входах; сейчас — что видит бот по текущим окнам."""
    out = _attempt_lines("safe", since_ts, until_ts)
    zs = [r["z"] for r in storage.lock_attempts(since_ts, "dry", until_ts, strategy="safe") if r.get("z") is not None]
    if zs:
        out.append(f"Запас Z на сигналах: медиана {_median(zs):.1f}, самый малый {min(zs):.1f}")
    if until_ts is None and on("safe"):
        out += safe_now_lines()
    return out


def safe_now_lines(now: float | None = None) -> list[str]:
    """Что 🛡 видит прямо сейчас по каждой монете (для экрана стратегии)."""
    now = time.time() if now is None else now
    out = []
    for asset in coins("safe"):
        w = windows.current(asset, now)
        if w is None:
            out.append(f"Сейчас {asset.upper()}: окна нет")
            continue
        t_left = w.end - now
        hi = safe_hi(asset)
        if t_left > hi + 1e-9:
            out.append(f"Сейчас {asset.upper()}: до конца окна {mmss(t_left)}, участок входа — с {mmss(hi)}")
            continue
        ok, info = eval_safe(w, now)
        z = info.get("z")
        out.append(f"Сейчас {asset.upper()}: до конца {t_left:.0f} с"
                   + (f", лидер {info['side']}" if info.get("side") else "")
                   + (f", Z {z:.1f} (нужно ≥{info['zreq']:g})" if z is not None else "")
                   + (f", ask {info['ask']:.2f}" if info.get("ask") is not None else "")
                   + (" — вход" if ok else f" — {info.get('why', '')}"))
    return out


# ------------------------------------------------------------- итоги ----

def _is_buy(t: dict) -> bool:
    return (t.get("size_usdc") or 0) > 0 and not str(t.get("status") or "").startswith("SKIP")


def row_pnl(t: dict, outcome: str) -> float:
    """Итог ставки; у 👣 с хеджем и у 🧮/🪂 со стопом — вместе с купленной другой стороной (она платит, когда наша
    сторона проиграла)."""
    if not _is_buy(t):
        return 0.0
    pnl = (t["shares"] if outcome == t["side"] else 0.0) - t["size_usdc"] - (t["fee_usdc"] or 0.0)
    h_sh = t.get("hedge_shares") or 0.0
    if h_sh > 0:
        pnl += (h_sh if outcome != t["side"] else 0.0) - (t.get("hedge_usdc") or 0.0) - (t.get("hedge_fee") or 0.0)
    return pnl


async def _official(t: dict, now: float, cache: dict) -> str | None:
    key = (t["tf"], t["asset"], t["start_ts"])
    if key in cache:
        return cache[key]
    if t["tf"] == "4h":
        o = await windows.outcome4(t["asset"], t["start_ts"], t["slug"]) if now - t["end_ts"] >= SETTLE_LAG_SEC else None
    elif t["tf"] == "15m":            # своих окон 15m в базе нет (у них тот же старт, что у 5m) — только по Gamma
        o = None
        if now - t["end_ts"] >= SETTLE_LAG_SEC:
            try:
                o = await market_discovery.get_resolution(t["slug"])
            except Exception:  # noqa: BLE001
                o = None
            await asyncio.sleep(0.2)
    else:
        o = storage.window_outcome(t["asset"], t["start_ts"])
        if o is None and now - t["end_ts"] >= SETTLE_LAG_SEC:
            try:
                o = await market_discovery.get_resolution(t["slug"])
            except Exception:  # noqa: BLE001
                o = None
            if o in ("UP", "DOWN"):
                storage.window_upsert(t["asset"], t["start_ts"], outcome=o)
            await asyncio.sleep(0.2)
    cache[key] = o
    return o


def settle_text(t: dict, outcome: str, pnl: float) -> str:
    win = outcome == t["side"]
    hedge = ""
    if (t.get("hedge_shares") or 0) > 0:
        other = "DOWN" if t["side"] == "UP" else "UP"
        hedge = (f" + {'🛑 стоп' if t['strategy'] in MARGIN else '🛡 хедж'} {other} ${t['hedge_usdc']:.2f} "
                 f"по {t['hedge_price']:.3f}")
    return (f"{'🟢' if win else '🔴'} {META[t['strategy']]['short']} {t['asset'].upper()}: исход {outcome}, ставка "
            f"{t['side']} ${t['size_usdc']:.2f} по {t['price']:.3f}{hedge} → {pnl:+.2f} USDC")


async def settle_trades(now: float | None = None) -> int:
    """Итоги ставок по официальному исходу. Реальные — в Telegram."""
    now = time.time() if now is None else now
    n = 0
    cache: dict = {}
    for t in storage.trades_open(int(now - 30)):
        if t["end_ts"] < now - SETTLE_MAX_AGE_SEC:
            continue
        o = await _official(t, now, cache)
        if o not in ("UP", "DOWN"):
            continue
        pnl = round(row_pnl(t, o), 4)
        if storage.trade_settle(t["id"], o, pnl):
            n += 1
            if not t["dry_run"] and _is_buy(t):
                await notify(settle_text(t, o, pnl))
    return n


def trade_stats(since_ts: int = 0, live_only: bool = False, p: str | None = None, asset: str | None = None,
                until_ts: int | None = None) -> dict:
    rows = [t for t in storage.trades_since(since_ts, p) if bool(t["dry_run"]) != live_only
            and (asset is None or t["asset"] == asset) and (until_ts is None or t["ts"] < until_ts)]
    return _stats(rows)


def live_cap_lines(p: str) -> list[str]:
    """⚡: тест до потолка реала и выше него — по второй строке видно, стоит ли поднять потолок реала."""
    if p != "imp":
        return []
    cap, hi = live_cap(p), price_range(p)[1]
    head = f"Потолок цены реальных ставок: {cap:.2f}" + (" (как у теста)" if cap >= hi - 1e-9 else
                                                         f" (тест ставит до {hi:.2f})")
    rows = [t for t in storage.trades_since(0, p) if t["dry_run"]]
    ask = lambda t: t["ask"] if t.get("ask") is not None else t["price"]  # noqa: E731
    below = [t for t in rows if ask(t) is not None and ask(t) <= cap + 1e-9]
    above = [t for t in rows if ask(t) is not None and ask(t) > cap + 1e-9]
    if not above and cap >= hi - 1e-9:
        return [head]
    return [head, stats_line(f"Тест до {cap:.2f}", _stats(below)),
            stats_line(f"Тест выше {cap:.2f} (реал их пропускает)", _stats(above))]


def _stats(rows: list) -> dict:
    bets = [t for t in rows if _is_buy(t)]
    settled = [t for t in bets if t["outcome"]]
    wins = sum(1 for t in settled if t["outcome"] == t["side"])
    return {"bets": len(bets), "settled": len(settled), "wins": wins,
            "pnl": sum(t["pnl_usdc"] or 0.0 for t in settled),
            "staked": sum((t["size_usdc"] or 0.0) + (t.get("hedge_usdc") or 0.0) for t in settled),
            "avg_price": (sum(t["price"] for t in bets) / len(bets)) if bets else None,
            "skipped": sum(1 for t in rows if str(t["status"] or "").startswith("SKIP")),
            "hedged": sum(1 for t in bets if (t.get("hedge_shares") or 0) > 0 and t.get("strategy") not in MARGIN),
            "stops": sum(1 for t in bets if (t.get("hedge_shares") or 0) > 0 and t.get("strategy") in MARGIN)}


def stats_line(name: str, st: dict) -> str:
    if not st["bets"]:
        return f"{name}: ставок нет"
    s = f"{name}: {bets_text(st['bets'])}"
    if st["avg_price"]:
        s += f" (ср. цена {st['avg_price']:.3f})"
    if st["settled"]:
        s += (f", выигр. {st['wins']}/{st['settled']}, {st['pnl']:+.2f} $"
              + (f" ({st['pnl'] / st['staked'] * 100:+.1f}%)" if st["staked"] else ""))
    if st.get("hedged"):
        s += f", 🛡 с хеджем {st['hedged']}"
    if st.get("stops"):
        s += f", 🛑 стопов {st['stops']}"
    return s


def day_text(p: str, now: float | None = None) -> str:
    now = time.time() if now is None else now
    day = int(now // 86400) * 86400
    test, real = trade_stats(day, False, p), trade_stats(day, True, p)

    def part(st):
        if not st["bets"]:
            return "ставок нет"
        return bets_text(st["bets"]) + (f", {st['pnl']:+.2f} $" if st["settled"] else "")
    s = f"тест — {part(test)}"
    if real["bets"] or (on(p) and live(p)):
        s += f"; реальные — {part(real)}"
    return s


def why_lines(p: str, top: int = 4) -> list[str]:
    c = _why.get(p)
    if not c:
        return []
    return [f"  {why} — {n}" for why, n in c.most_common(top)]


async def run_forever() -> None:
    """Тик раз в секунду: окна (запись, рынки, исходы) и стратегии; отдельно — исходы и итоги (запросы к Gamma) и
    быстрый цикл 🔒 Замка (на его участке входа — каждые LOCK_POLL_MS мс)."""
    await asyncio.sleep(3)
    from src import chain_follow, fastfeed, follow, hf, volfeed
    await asyncio.gather(_tick_loop(), _settle_loop(), _lock_loop(), follow.run_forever(), chain_follow.run_forever(),
                         fastfeed.run_forever(), hf.run_forever(), volfeed.run_forever())


async def _tick_loop() -> None:
    last_trim = 0.0
    while True:
        try:
            now = time.time()
            windows.tick(now)
            tick(now)
            if time.monotonic() - last_trim >= 3600:
                last_trim = time.monotonic()
                windows.trim(now)
        except Exception as exc:  # noqa: BLE001
            log.warning("tick: %s", exc)
        await asyncio.sleep(1.0 - (time.time() % 1.0) + 0.05)


async def _settle_loop() -> None:
    while True:
        try:
            await refresh_bank()
        except Exception as exc:  # noqa: BLE001
            log.warning("bank: %s", exc)
        await asyncio.sleep(30)
        try:
            await windows.settle()
            await settle_trades()
        except Exception as exc:  # noqa: BLE001
            log.warning("settle: %s", exc)
