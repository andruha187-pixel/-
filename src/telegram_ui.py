"""
Телеграм: кнопочное меню бота стратегий и уведомления.

/menu — главный экран: режим, по каждой стратегии — вкл/выкл, 🧪/🔴, монеты, ставка, итог за сегодня.
  🛡 Сейф / ⚡ Импульс / 🔒 Замок / 👣 След / 🎯 Недооценка ETH / 🏃 Погоня — экран стратегии: вкл/выкл,
     🧪 тест / 🔴 реально (с подтверждением),
     монеты (нажатие — вкл/выкл), ставка ($ или % банка), параметры правила (✏️ — своё значение сообщением),
     итоги, почему не было ставок.
  📊 Статистика · 📤 Файлы (ставки, окна 5m с путём и стаканом до открытия, окна 4h) · ⚙️ Общие (стоп, банк)
  🔎 Боты на GitHub — поиск чужих ботов Up/Down по коду (токен GitHub: переменная GITHUB_TOKEN или сообщением —
     такое сообщение бот сразу удаляет), итог — zip сюда.
  🔴 Включить LIVE (с подтверждением) / 🧪 Выключить LIVE.
Управлять может только чат из TELEGRAM_CHAT_ID. Изменения хранятся в базе.
"""
from __future__ import annotations
import logging
import re
import time

from telegram import Update, InlineKeyboardButton as Btn, InlineKeyboardMarkup
from telegram.ext import Application, CommandHandler, CallbackQueryHandler, ContextTypes, MessageHandler, filters

from config import settings
from src import atr_feed, chainlink_feed, runtime_state, storage, strategies as S, windows

log = logging.getLogger("telegram")

_app: Application | None = None
TG_TEXT_LIMIT = 4096
chainlink_feed.NO_PRICE_EFFECT = "⚡ 🎯 🏃 🔒 🛡 не входят"       # 👣 и ⛓ работают и без неё (по сделкам кошелька)
_await: dict = {"kind": None}
BACK = Btn("◀️ Назад", callback_data="m")
STAKE_PRESETS = {"imp": (3, 5, 10, 20), "lock": (5, 10, 20, 50), "follow": (5, 10, 20, 50), "safe": (5, 10, 20, 50),
                 "followc": (5, 10, 20, 50),
                 "ethv": (5, 10, 20), "ethc": (5, 10, 20), "ethc2": (5, 10, 20), "ethc3": (5, 10, 20)}
PCT_PRESETS = {"safe": (10, 20)}             # кнопки «% банка» (у остальных — только ✏️)
STOP_PRESETS = (0, 25, 50, 100)

# Что показал архив 20.10–09.12 (ставка $1, комиссия тейкера учтена) — для экранов стратегий
BACKTEST = {
    "safe": "Разбор 12.12, исправлен 13.12 (в архиве цены лежали с округлением, и входы ровно по 0.95 и 0.99 в разбор "
            "не попадали). Архив 20.10–12.12 (53 дня, комиссия учтена), чистые цены как вживую: при цене 0.96–0.98 — BTC 153 "
            "ставки (~3 в день), ETH за 6–15 с — 44: ни одного проигрыша, +2.7% на ставку. При 0.95–0.99 было бы 505 ставок и "
            "4 проигрыша: BTC по 0.99 (206 входов, доход около нуля) и ETH по 0.95. Поэтому цена 0.96–0.98.\n"
            "Честно: 100% не бывает — на XRP, BNB, HYPE тот же фильтр проигрывал (рывки, почти ничьи), поэтому только BTC и "
            "ETH. Один проигрыш по 0.97 съедает ~36 выигрышей. В стакане BTC по лучшей цене обычно ~$1 200, ETH — ~$140: выше "
            "ставку на ETH не поднимать.",
    "ethv": "Разбор 13.12. Архив 20.10–12.12, таблица «как часто лидер реально выигрывал» строилась на одной половине и "
            "проверялась на другой: ~15 ставок в день, выигрыш 86% при средней цене 0.83, +3.2% на ставку; по неделям — "
            "6 из 8 в плюсе, 2 около нуля. Вход на 2 с позже — +2.4%, на 4 с — ноль (скорость решает). На других монетах "
            "то же правило около нуля или в минусе (XRP, BNB, DOGE — минус) — поэтому только ETH, и плюс на ETH тоже может "
            "оказаться случайностью. Не «без проигрышей»: проигрывает ~1 из 7. Стакан ETH тонкий — ставка до $20–50. "
            "Сейчас только тест: смотрим, повторится ли вживую.",
    "ethc": "Идея открытого бота doge-8 («Prob Chase»). Честный архив — 20.10–12.12, пока лента бота была свежей "
            "(таблица «обычной» цены по одной половине, проверка на другой): ETH — 1.9 ставки в день, 60% выигрышей при "
            "цене 0.56, +12% на ставку, обе половины в плюсе; BTC — 1.5 в день, 62%, +19%, но при входе через 2 с — ноль. "
            "С 14.12 лента бота опаздывает на секунды: и запись архива, и тест «покупали» по ценам, которых уже не было "
            "(14–17.12 на ETH — 94% выигрышей), поэтому свежие цифры завышены. v3.3.10: стакан отстаёт от биржи больше "
            "1 с — не входит. BTC сначала только в тесте (💰 Реал — ETH).",
    "ethc2": "🏃 Погоня с порогом ±0.04% вместо ±0.053% — отдельная стратегия: свои настройки, тест/реал, своя ставка "
             "в окне; с 🏃 друг другу не мешают. Честный архив 20.10–12.12 (лента свежая; таблица по одной половине, "
             "проверка на другой): ETH — 3.7 ставки в день, 64% при цене 0.58, +14% на ставку (половины +10% и +17%), "
             "через 2 с +9%; BTC — 3.0 в день, 63%, +16% (половины +28% и +5%), через 2 с — около нуля. Где входят обе "
             "🏃 (≈1.3 окна в день на монету) — обе ставки +23…27%: если обе в реале по одной монете, там ставка "
             "двойная. Окна, где входит только ±0.04: +8–9%; только ±0.053: −10% (мало случаев). Порог подобран по тем "
             "же данным. Тест 17–18.12 (11 ставок, 9 выиграли) завышен опозданием ленты.",
    "ethc3": "То же правило, что у 🏃-2, но цена — Binance прямо сейчас, а не с задержкой ~2 с, как у 🏃 и 🏃-2. Разбор "
             "22.12: архив 20.10–30.11 и 18–21.12 (дни, когда лента была свежей), пересечение — по каждой сделке Binance, "
             "покупка — по стакану через 0.2–0.8 с: BTC за 118–30 с — 124 покупки, 76% выигрышей при цене 0.54, +49 ±11% "
             "на ставку; ETH за 90–30 с — 40, 72% при 0.56, +32 ±14% (раньше 90 с у ETH — около нуля). Если купить на ~2 с "
             "позже — BTC +19 ±24%.\n"
             "Главное — скорость: рынок догоняет Binance за 0.2–0.5 с, и у 58% сигналов BTC и 75% ETH цена к приходу "
             "ордера уже ушла. Поэтому тест честный: покупает не по цене сигнала, а по стакану через 0.25 с (реальный "
             "ордер идёт ~0.18 с), с теми же повторами, что у реального; не досталось — «не успел», это не ставка. "
             "Порог и участок подобраны по тем же данным — вживую может быть хуже: за 18–21.12 отдельно — 19 покупок, 12 "
             "выиграли, BTC около нуля.",
    "followc": "Тот же кошелёк hanbaoji888, что у 👣, но без угадывания: бот подписан на события его сделок в "
               "блокчейне Polygon (биржа Polymarket пишет каждую сделку событием OrderFilled). Разбор 15.12: время его "
               "сделки в блокчейне отстаёт от потока биржи на 0.6 с в медиане (95% — до 1.5 с), а публичная история — "
               "на ~3 мин. Когда сделка точно его, 👣 зарабатывал: 116 реальных ставок, 1 проигрыш, +$123 (+2.6%); "
               "его собственные окна 10–15.12 — 2 проигрыша на 271. Настройки по умолчанию — из того же разбора: "
               "его цена 0.95–0.98, за 45–5 с до конца (все 4 проигрыша 👣 после 13.12 — входы за 48–54 с).\n"
               "Пока это тест рядом с 👣: сравниваем, сколько его сделок видно и насколько быстро. Задержку из "
               "блокчейна видно на экране (позже потока биржи на N с).\n"
               "15.12 подписка бесплатного узла молча глохла (0 из 5 его сделок), поэтому в зоне ставок бот ещё и сам "
               "раз в секунду спрашивает новые блоки (⚡ опрос; находит на ~0.8 с позже живой подписки), а подписку "
               "обновляет раз в 4 мин. Кто принёс сделку первым — ниже и в столбце src файла follow_chain.",
    "imp": "Честный архив — 20.10–12.12, пока лента бота была свежей (ставка $5, цена 0.55–0.70): BTC 2.5 ставки в "
           "день, 75% выигрышей, +13% на ставку; ETH 2.1 в день, 74%, +13%; HYPE +15%, BNB +5%; SOL, XRP, DOGE — около "
           "нуля. С 14.12 лента бота опаздывает на секунды, поэтому и запись архива, и тест завышены (все монеты ≈ +40% "
           "на ставку): бот «покупал» по ценам, которых уже не было. Реальные 15–17.12: до 0.70 исполнилось 2 попытки из "
           "17 — по той же причине. v3.3.10: стакан отстаёт от биржи больше 1 с — не входит.",
    "lock": "Как hanbaoji888 (его сторона = лидер по формуле Polymarket в 97–98% сделок). Пересчёт 13.12 с чистыми ценами "
            "(архив 20.10–12.12, за 15–6 с, ask 0.95–0.98): BTC — 408 ставок (~8 в день), 4 проигрыша, +2.3% на ставку; "
            "ETH — 373 ставки, 12 проигрышей, −0.1% — без выгоды, поэтому по умолчанию только BTC. Главное — скорость: если "
            "входить на 2 с позже, купить удаётся лишь в 29% случаев и уже в минус. Поэтому ордера подписаны заранее, а тест "
            "пишет, держится ли цена через 0.5 и 1 с. Без проигрышей — это 🛡 Сейф (тот же замок с фильтром по запасу Z).",
    "follow": "Его сделки: 02–09.12 — 536 из 536 в плюс, 09–12.12 — 226 из 229 (+1.7% на сделку). Сигналы его «почерка» "
              "чаще чужие (тот же размер), но по итогу не хуже его собственных; его история приходит через ~2.5 мин — "
              "подтверждать ею вход нельзя.\n"
              "Разбор 11.12: проигрыши — сигналы за 55–60 с сразу после рывка цены → 🪜 частями с 50 с.\n"
              "Разбор 12.12 (три проигрыша 05:09–05:28): каждый — внезапный рывок BTC на $18–55 за 1–2 с в тихом "
              "рынке; при входе всё выглядело нормально. Заранее такое не видно: на архиве 50 дней ни волатильность, "
              "ни недавние рывки, ни время суток, ни проигрыш перед этим не отделяют плохие входы (после проигрыша "
              "следующий час даже спокойнее). Стабильно плохо одно — первый сигнал за 20–35 с: −1.1% (5m) и −2.0% "
              "(15m) на ставку в обеих половинах архива.\n"
              "v2.9: ⏭ такие окна пропускаем, 🪜 сразу только «разведка» в 5 акций. 263 живых сигнала при $80: +$225 "
              "вместо +$175, минусы −$25 вместо −$180. Архив: +0.02% → +0.22% на вход (с задержкой 2 с: −0.14% → "
              "+0.12%).\n"
              "Разбор 15.12: «авто» размеров было выключено, и бот ставил по списку «50,75,80,120» — 370 из 453 "
              "сигналов были чужими сделками на 50 акций / $50 (он так не ставит: 80/81/120). Реальные ставки: когда "
              "он был с нами — 116, 1 проигрыш, +$123; когда в окне не торговал — 206, 5 проигрышей, −$35; когда стоял "
              "против нас — 5 из 5 проигрышей, −$189. v3.3: авто снова включено; рядом — ⛓ След-блокчейн (его "
              "настоящие сделки из блокчейна) для сравнения.",
}


def _fit(text: str) -> str:
    return text if len(text) <= TG_TEXT_LIMIT else text[:TG_TEXT_LIMIT - 2].rstrip() + "\n…"


def _menu(*rows) -> InlineKeyboardMarkup:
    return InlineKeyboardMarkup([list(r) for r in rows if r])


def _mark(ok: bool) -> str:
    return "✅ " if ok else ""


def _same(a: float, b: float) -> bool:
    return abs(float(a) - float(b)) < 1e-9


def _assets(p: str) -> list[str]:
    if p == "ethv":
        return ["eth"]
    if p in S.CHASE:
        return list(runtime_state.CHASE_ASSETS)          # 🏃: ETH и (v3.3.8) BTC — у обеих есть таблица «обычной» цены
    return settings.ASSETS


# ------------------------------------------------------------ главное ----

def strat_line(p: str) -> str:
    st = "✅" if S.on(p) else "⏸"
    mode = "🔴" if S.live(p) else "🧪"
    coins = " ".join(a.upper() for a in S.coins(p)) or "монет нет"
    return f"{S.META[p]['name']}: {st} {mode} · {coins} · {S.stake_text(p)} · сегодня: {S.day_text(p)}"


def warnings() -> list[str]:
    now = time.time()
    out = []
    out.append(chainlink_feed.price_line(now))           # v3.3.13: откуда цена и насколько точна (или почему её нет)
    if not any(atr_feed.get(a, now) for a in settings.ASSETS):
        out.append("⚠️ Нет ATR с Binance — ⚡ Импульс не войдёт.")
    if not settings.USE_LIVE_BOOK_STREAM:
        out.append("⚠️ USE_LIVE_BOOK_STREAM=false — без живого стакана ставок не будет.")
    from src import health
    worst = health.worst_lag_ms(10)
    if worst > max(1000.0, float(settings.BOOK_MAX_LAG_MS or 0)):
        out.append(f"⚠️ Лента биржи опаздывала до {worst / 1000:.1f} с за 10 мин — в эти моменты ⚡ 🏃 🔒 🛡 не входят "
                   "(стакан бота уже не настоящий). Подробно — ⚙️ Общие.")
    return out


def main_text() -> str:
    b, src = S.bank()
    stop = float(runtime_state.get("stop") or 0)
    lines = ["🤖 Бот стратегий Polymarket Up/Down", "", "Режим: " + S.mode_text()]
    lines += [strat_line(p) for p in S.ORDER]
    lines.append((f"Банк: ${b:.2f} ({src})" if b is not None else f"Банк: {src}")
                 + (f" · дневной стоп реальных −${stop:g}" if stop > 0 else " · без дневного стопа"))
    why = S.live_blocked() if not runtime_state.get("dry_run") else None
    if why and any(S.on(p) and S.live(p) for p in S.ORDER):
        lines.append(f"⚠️ Реальные ставки сейчас не уходят: {why}")
    lines.append(windows.status_line())
    lines += warnings()
    return "\n".join(lines)


def main_markup() -> InlineKeyboardMarkup:
    live_btn = (Btn("🔴 Включить LIVE", callback_data="lv") if runtime_state.get("dry_run")
                else Btn("🧪 Выключить LIVE (в DRY RUN)", callback_data="lv"))
    strat = [Btn(S.META[p]["short"], callback_data=f"s:{p}") for p in S.ORDER]
    return _menu(
        *(tuple(strat[i:i + 2]) for i in range(0, len(strat), 2)),
        (Btn("📊 Статистика", callback_data="st"), Btn("📤 Файлы", callback_data="fx"),
         Btn("⚙️ Общие", callback_data="g")),
        (Btn("🔎 Боты на GitHub", callback_data="gh"),),
        (live_btn,),
        (Btn("🔄 Обновить", callback_data="m"),),
    )


NO_KEY_TEXT = ("❌ Нет POLY_PRIVATE_KEY — реальные ордера невозможны. Добавь ключ отдельного кошелька в переменные "
               "окружения и перезапусти бота.")


def confirm_live_text() -> str:
    live_s = [S.META[p]["name"] for p in S.ORDER if S.on(p) and S.live(p)]
    lines = ["⚠️ Включить LIVE? Реальные ордера пойдут по стратегиям, у которых 🔴 реально:",
             ", ".join(live_s) if live_s else "сейчас ни одной — все в 🧪 тесте (LIVE ничего не изменит, пока не "
                                               "переключишь стратегию в 🔴)."]
    stop = float(runtime_state.get("stop") or 0)
    lines.append(f"Дневной стоп: −${stop:g}." if stop > 0 else "Дневного стопа нет (⚙️ Общие).")
    return "\n".join(lines)


# ---------------------------------------------------------- стратегия ----

PARAMS = {
    "imp": (("win", "⏱ Окно"), ("price", "💲 Цена"), ("live", "💰 Реал до"), ("chase", "🏃 Догон"), ("atr", "📏 ATR"),
            ("mom", "🚀 Ход")),
    "ethv": (("win", "⏱ Окно"), ("price", "💲 Цена"), ("edge", "📏 Перекос")),
    "ethc": (("win", "⏱ Окно"), ("pmax", "💲 Цена до"), ("cross", "📏 Отрыв %"), ("lag", "📉 Отставание"),
             ("chase", "🏃 Догон"), ("lcoins", "💰 Реал")),
    "ethc2": (("win", "⏱ Окно"), ("pmax", "💲 Цена до"), ("cross", "📏 Отрыв %"), ("lag", "📉 Отставание"),
              ("chase", "🏃 Догон"), ("lcoins", "💰 Реал")),
    "ethc3": (("win", "⏱ Окно BTC"), ("wineth", "⏱ Окно ETH"), ("pmax", "💲 Цена до"), ("cross", "📏 Отрыв %"),
              ("lag", "📉 Отставание"), ("chase", "🏃 Догон"), ("lcoins", "💰 Реал")),
    "lock": (("win", "⏱ Окно"), ("price", "💲 Цена"), ("gap", "📏 Зазор"), ("tries", "🔁 Попытки")),
    "safe": (("rules", "📶 Пороги Z"), ("price", "💲 Цена"), ("long", "📏 Раньше 15 с"), ("tries", "🔁 Ордеров"),
             ("fast", "⚡ Биржи")),
    "follow": (("win", "⏱ Окно"), ("price", "💲 Цена"), ("sizes", "📦 Размеры"), ("lead", "🧭 Лидер"),
               ("tf", "🕐 Рынки"), ("split", "🪜 Частями"), ("skip", "⏭ Пропуск"), ("hedge", "🛡 Хедж")),
    "followc": (("win", "⏱ Окно"), ("price", "💲 Цена"), ("lead", "🧭 Лидер"), ("skip", "⏭ Пропуск")),
}
PARAMS_PER_ROW = 4
PROMPTS = {
    ("imp", "win"): "✏️ Участок входа ⚡ — секунд до конца окна 5m: «3:40-1:00» или «220-60».",
    ("imp", "price"): "✏️ Цена ведущей стороны ⚡: «0.55-0.72». На архиве выше 0.72 рынок оценивает ход честно.",
    ("imp", "live"): "✏️ Потолок цены для реальных ставок ⚡ — например «0.70». Тест всё равно ставит по всему диапазону "
                     "«💲 Цена», и на экране ⚡ видно, как идут ставки выше потолка: если хорошо — потолок можно поднять. "
                     "«нет» — реальные как тест.",
    ("imp", "chase"): "✏️ 🏃 Догон ⚡: «да» — реальный ордер сразу с потолком «💰 Реал до» (цена после сигнала убегает за "
                      "1–4 с, ордер по цене сигнала + 1¢ не успевает; купится по лучшей цене стакана, но не дороже "
                      "потолка), ордера подписаны заранее; «нет» — как раньше: цена сигнала + 1¢.",
    ("imp", "atr"): "✏️ Отрыв от страйка ⚡, ATR — например «1.5» (0 — без условия).",
    ("imp", "mom"): "✏️ Ход цены за 20 с в сторону ставки ⚡, % — например «0.03» (0 — без условия).",
    ("ethv", "win"): "✏️ Участок входа 🎯 — секунд до конца окна: «30-6» (на архиве плюс именно здесь; раньше 30 с — "
                     "минус).",
    ("ethv", "price"): "✏️ Цена лидера 🎯: «0.71-0.95» (ровно 0.70 на архиве хуже).",
    ("ethv", "edge"): "✏️ Перекос 🎯: насколько по архиву лидер выигрывает чаще, чем стоит — «0.05» (5 пунктов); «0.10» — "
                      "ставок вдвое меньше, на архиве +5% на ставку вместо +3%.",
    ("ethc", "win"): "✏️ Участок 🏃 — секунд до конца окна: «90-30».",
    ("ethc", "pmax"): "✏️ Самая высокая цена стороны 🏃 — «0.65».",
    ("ethc", "cross"): "✏️ Отрыв 🏃: какой отрыв прогноза итоговой средней от страйка должен пересечь, % — «0.053» (у "
                       "doge-8 — $25 на BTC; меньше — ставок больше, на архиве хуже).",
    ("ethc", "lag"): "✏️ Отставание 🏃: насколько цена стороны ниже обычной при таком отрыве — «0.10» (10 пунктов).",
    ("ethc", "lcoins"): "✏️ По каким монетам 🏃 ставит РЕАЛЬНО (остальные включённые — только тест): «eth», «eth,btc» "
                        "или «нет». BTC добавлена 17.12 — сначала пусть покажет себя в тесте.",
    ("ethc", "chase"): "✏️ 🏃 Догон 🏃 Погони: «да» — реальный ордер сразу с потолком «💲 Цена до» (цена после сигнала "
                       "убегает за 2–4 с; купится по лучшей цене стакана, но не дороже потолка), ордера готовые; «нет» — "
                       "как раньше: цена сигнала + 1¢.",
    ("ethc2", "win"): "✏️ Участок 🏃-2 — секунд до конца окна: «90-30».",
    ("ethc2", "pmax"): "✏️ Самая высокая цена стороны 🏃-2 — «0.65».",
    ("ethc2", "cross"): "✏️ Отрыв 🏃-2, % — «0.04» (у 🏃 — 0.053). Пороги двух 🏃 можно ставить любые — друг другу не "
                        "мешают.",
    ("ethc2", "lag"): "✏️ Отставание 🏃-2: насколько цена стороны ниже обычной при таком отрыве — «0.10».",
    ("ethc2", "lcoins"): "✏️ По каким монетам 🏃-2 ставит РЕАЛЬНО, когда она 🔴 (остальные включённые — тест): «eth», "
                         "«btc», «eth,btc» или «нет». Если и 🏃 в реале по той же монете — в окне с сильным рывком "
                         "купят обе (двойная ставка).",
    ("ethc2", "chase"): "✏️ 🏃 Догон 🏃-2: «да» — реальный ордер сразу с потолком «💲 Цена до», ордера готовые; «нет» — "
                        "цена сигнала + 1¢.",
    ("ethc3", "win"): "✏️ Участок 🏃-3 по BTC — секунд до конца окна: «118-30» (на архиве плюс на всём участке; ближе к "
                      "концу — больше: за 90–30 с +77%, за 118–91 с +20%).",
    ("ethc3", "wineth"): "✏️ Участок 🏃-3 по ETH — секунд до конца окна: «90-30» (раньше 90 с на архиве — около нуля).",
    ("ethc3", "pmax"): "✏️ Самая высокая цена стороны 🏃-3 — «0.65» (на архиве BTC по 0.65–0.70 — ещё +17%, дальше меньше).",
    ("ethc3", "cross"): "✏️ Отрыв 🏃-3, % — «0.04». На архиве 0.03 — сигналов больше, но прибыль на ставку меньше.",
    ("ethc3", "lag"): "✏️ Отставание 🏃-3: насколько цена стороны ниже обычной при таком отрыве — «0.10».",
    ("ethc3", "lcoins"): "✏️ По каким монетам 🏃-3 ставит РЕАЛЬНО, когда она 🔴 (остальные включённые — тест): «eth», «btc», "
                         "«eth,btc» или «нет». Если 🏃 или 🏃-2 в реале по той же монете — в одном окне могут купить обе.",
    ("ethc3", "chase"): "✏️ 🏃 Догон 🏃-3: «да» — реальный ордер сразу с потолком «💲 Цена до», ордера готовые (так же "
                        "считает и тест); «нет» — цена сигнала + 1¢.",
    ("lock", "win"): "✏️ Участок входа 🔒 — секунд до конца окна 5m: «15-6». На архиве лучше всего 15–6 (с 18 с уже хуже).",
    ("lock", "price"): "✏️ Цена лидера 🔒: «0.95-0.98». Верхняя граница — потолок ордера (по ней подписываем заранее).",
    ("lock", "gap"): "✏️ Зазор 🔒: насколько прогноз итоговой средней должен отличаться от средней на старте, % — например "
                     "«0.002» (0 — без условия; на архиве с 0.002 — меньше ставок, проигрышей чуть реже).",
    ("lock", "tries"): "✏️ Попыток купить 🔒 за окно, если ордер не исполнился (1–5). Столько ордеров и подписываем заранее "
                       "на каждую сторону.",
    ("safe", "rules"): "✏️ Пороги 🛡 «секунд до конца:Z» через запятую — например «10:3, 15:4, 20:6, 62:12»: за 6–10 с "
                       "нужен запас Z≥3, 10–15 с — Z≥4, 15–20 с — Z≥6, 20–62 с — Z≥12 (ровно на границе — следующий, "
                       "более строгий). Это пороги из архива: мягче — появляются проигрыши.",
    ("safe", "price"): "✏️ Цена лидера 🛡: «0.96-0.98» (ровно по 0.95 и 0.99 на архиве были проигрыши). Верхняя граница — "
                       "потолок ордера (по ней подписываем заранее).",
    ("safe", "long"): "✏️ Каким монетам можно входить раньше, чем за 15 с до конца (там пороги Z 6 и 12): «btc» — по "
                      "архиву только BTC (у ETH там был проигрыш); «btc,eth»; «нет» — всем только за 6–15 с.",
    ("safe", "tries"): "✏️ Сколько ордеров 🛡 за окно (1–10): не исполнился или исполнился частично — бот ждёт, пока условие "
                       "снова выполнится, и шлёт ещё (до конца участка входа).",
    ("safe", "fast"): "✏️ Проверка быстрыми ценами бирж (BTC): «да» — входим, только если и по Binance + Coinbase (они "
                      "опережают Chainlink на 1–2 с) запас не ниже порога; «нет» — только по Chainlink, как в архиве.",
    ("follow", "win"): "✏️ Где ловить его сделки — секунд до конца окна: «62-5» (у него 7–60, чаще ~42).",
    ("follow", "price"): "✏️ Цена 👣: «0.95-0.99» — и его сделки, и наша покупка (верх — потолок нашего ордера).",
    ("follow", "sizes"): "✏️ Размеры его почерка: «авто» — бот сам берёт их из его последних сделок и обновляет, если он "
                         "сменит сумму (по умолчанию); или свой список через запятую «80,81,120» — N акций или на $N "
                         "(тогда авто выключится).",
    ("follow", "lead"): "✏️ Только если его сторона = лидер по формуле Polymarket: «да» или «нет».",
    ("follow", "tf"): "✏️ Рынки: «5m,15m», «5m» или «15m».",
    ("follow", "split"): "✏️ 🪜 Вход частями, если сигнал пришёл раньше, чем за N с до конца (до начала 60-секундной "
                         "средней): «5% 10» — сразу 5% ставки (не меньше 5 акций — «разведка»), остаток через 10 с, если "
                         "цена ещё в коридоре и лидер тот же; «50 5% 10» — и порог N=50 с; «нет» — сразу всей суммой. "
                         "На архиве чем меньше доля сразу, тем лучше: весь доход — в остатке после проверки.",
    ("follow", "skip"): "✏️ ⏭ Пропуск окна: если первый сигнал пришёл за N–M с до конца, в этом окне не ставим совсем. "
                        "«20-35» — по умолчанию (на архиве такие входы в минусе: поздно делить, рано для «замка»); "
                        "«нет» — не пропускать.",
    ("follow", "hedge"): "✏️ 🛡 Быстрый хедж: если по быстрым ценам бирж запас прогноза итоговой средней до цены старта "
                         "меньше Zσ, а другая сторона стоит ≤ цены — купить её на столько же акций. «тест» — только в "
                         "тест-ставках (копим статистику), «да» — и в реальных, «нет» — без хеджа; можно с числами: "
                         "«да 1.25 0.05» (Z и цена).",
    ("followc", "win"): "✏️ Его покупки за сколько секунд до конца брать ⛓: «45-5» (разбор 15.12: входы 👣 за 48–54 с "
                        "проиграли все 4).",
    ("followc", "price"): "✏️ Цена ⛓: «0.95-0.98» — и его покупки, и наша (верх — потолок нашего ордера).",
    ("followc", "lead"): "✏️ ⛓ только если его сторона = лидер по формуле Polymarket: «да» или «нет».",
    ("followc", "skip"): "✏️ ⏭ Пропускать окно, если его первая покупка за 20–35 с до конца (участок — как у 👣): «да» или "
                         "«нет». По его настоящим сделкам 09–15.12 (BTC 5m) за 20–35 с — 38 окон, 0 проигрышей, +2.5% "
                         "на ставку, поэтому у ⛓ по умолчанию «нет»; у 👣 пропуск свой.",
    ("g", "flip"): "✏️ 🛡 Переворот (реальные 🔒/🛡/👣/⛓): если ордер исполнился дешевле сигнала на ≥N¢, сразу купить другую "
                   "сторону на столько же акций, пока пара (наша цена + её) не дороже M. «да 5 1.15» — по умолчанию "
                   "(N=5¢, M=1.15: потеря ≤15% вместо всей ставки); «нет» — выключить.",
    ("all", "usd"): "✏️ Ставка в $ — например «5» (от 1 до 1000). Реальная — не меньше 5 акций.",
    ("all", "pct"): "✏️ Ставка в % банка — например «2» (от 0.1 до 100). Банк — баланс кошелька, а если не "
                    "читается — заданный в ⚙️ Общих; неизвестен — фиксированная $.",
    ("gh", "token"): "✏️ Пришли токен GitHub одним сообщением (начинается с ghp_ или github_pat_). Как сделать: "
                     "github.com → Settings → Developer settings → Personal access tokens → Tokens (classic) → Generate "
                     "new token; галочки не ставить, срок — 7 дней. Сообщение с токеном я сразу удалю из чата, токен держу "
                     "только в памяти до перезапуска.",
    ("g", "stop"): "✏️ Дневной стоп реальных ставок, $ — например «50» (0 — без стопа).",
    ("g", "bank"): "✏️ Банк вручную, $ — для ставок в % банка, если баланс кошелька не читается (0 — не задан).",
}


def _chase_current(p: str) -> dict:
    g = runtime_state.get
    win = lambda a: "{:g}–{:g} с".format(*S.chase_win(p, a))  # noqa: E731
    return {(p, "win"): win("btc"), **({(p, "wineth"): win("eth")} if p in S.QUICK else {}),
            (p, "pmax"): f"{g(f'{p}_pmax'):.2f}",
            (p, "cross"): f"±{g(f'{p}_cross'):g}%", (p, "lag"): f"{g(f'{p}_lag'):.2f}",
            (p, "lcoins"): (", ".join(a.upper() for a in S.live_coins(p)) or "ни одной — только тест"),
            (p, "chase"): (f"да — реальный ордер сразу с потолком {S.live_cap(p):.2f}, ордера готовые"
                           if g(f"{p}_chase") else "нет — цена сигнала + 1¢")}


def _current(p: str, kind: str) -> str:
    g = runtime_state.get
    if p == "gh":
        from src import gh_hunt
        return f"токен {gh_hunt.token_source()}"
    return {
        ("imp", "win"): f"{S.mmss(g('imp_from'))}–{S.mmss(g('imp_to'))}",
        ("imp", "price"): f"{g('imp_pmin'):.2f}–{g('imp_pmax'):.2f}",
        ("imp", "live"): (f"{S.live_cap('imp'):.2f}" + (" (как тест)" if S.live_cap("imp") >= g("imp_pmax") - 1e-9 else
                                                         f" (тест — до {g('imp_pmax'):.2f})")),
        ("imp", "chase"): (f"да — реальный ордер сразу с потолком {S.live_cap('imp'):.2f}, ордера готовые"
                           if g("imp_chase") else "нет — цена сигнала + 1¢"),
        ("imp", "atr"): f"{g('imp_atr'):g}", ("imp", "mom"): f"{g('imp_mom'):g}%",
        ("ethv", "win"): f"{g('ethv_from')}–{g('ethv_to')} с", ("ethv", "price"): f"{g('ethv_pmin'):.2f}–{g('ethv_pmax'):.2f}",
        ("ethv", "edge"): f"{g('ethv_edge'):.2f}",
        **{k: v for cp in S.CHASE for k, v in _chase_current(cp).items()},
        ("lock", "win"): f"{g('lock_from')}–{g('lock_to')} с", ("lock", "price"): f"{g('lock_pmin'):.2f}–{g('lock_pmax'):.2f}",
        ("lock", "gap"): f"{g('lock_gap'):g}%" if g("lock_gap") else "без условия", ("lock", "tries"): f"{g('lock_tries')}",
        ("safe", "rules"): f"{S.safe_rules_text()} ({g('safe_rules')})",
        ("safe", "price"): f"{g('safe_pmin'):.2f}–{g('safe_pmax'):.2f}",
        ("safe", "long"): ", ".join(a.upper() for a in runtime_state.long_coins()) or "ни одной (всем только за 6–15 с)",
        ("safe", "tries"): f"{g('safe_tries')}",
        ("safe", "fast"): "да (BTC)" if g("safe_fast") else "нет",
        ("follow", "win"): f"{g('follow_from')}–{g('follow_to')} с",
        ("follow", "price"): f"{g('follow_pmin'):.2f}–{g('follow_pmax'):.2f}", ("follow", "sizes"): _follow_sizes(),
        ("follow", "lead"): "да" if g("follow_lead") else "нет", ("follow", "tf"): str(g("follow_tf")),
        ("follow", "split"): (f"сигнал за ≥{g('follow_split_from')} с — сразу {g('follow_split_first'):g}%, остаток "
                              f"через {g('follow_split_wait'):g} с") if g("follow_split") else "нет (сразу всей суммой)",
        ("follow", "skip"): (f"первый сигнал за {g('follow_skip_to')}–{g('follow_skip_from')} с — окно не ставим"
                             if int(g("follow_skip_from") or 0) > int(g("follow_skip_to") or 0) else "нет"),
        ("followc", "win"): f"{g('followc_from')}–{g('followc_to')} с",
        ("followc", "price"): f"{g('followc_pmin'):.2f}–{g('followc_pmax'):.2f}",
        ("followc", "lead"): "да" if g("followc_lead") else "нет",
        ("followc", "skip"): (f"да: его первая покупка за {g('follow_skip_to')}–{g('follow_skip_from')} с — окно не "
                              f"ставим" if g("followc_skip") else "нет (ставим и за 20–35 с)"),
        ("g", "flip"): _flip_text(),
        ("follow", "hedge"): ({"on": "тест и реальные", "test": "только тест"}.get(g("follow_hedge"), "")
                              + f": запас < {g('follow_hedge_z'):g}σ и другая сторона ≤{g('follow_hedge_max'):.2f}"
                              if g("follow_hedge") in ("on", "test") else "нет"),
        ("g", "stop"): f"−${g('stop'):g}" if g("stop") else "без стопа",
        ("g", "bank"): f"${g('bank_manual'):g}" if g("bank_manual") else "не задан",
    }.get((p, kind), S.stake_text(p) if kind in ("usd", "pct") and p in S.META else "")


def strat_text(p: str, head: str = "") -> str:
    m = S.META[p]
    coins = " ".join(f"{a.upper()} {'✅' if a in S.coins(p) else '⏸'}" for a in _assets(p))
    lines = ([head, ""] if head else []) + [
        m["name"],
        f"Сейчас: {'✅ включена' if S.on(p) else '⏸ выключена'} · {'🔴 реально' if S.live(p) else '🧪 только тест'}",
        f"Правило: {S.rule_text(p)}",
        f"Монеты: {coins}",
        f"Ставка: {S.stake_text(p)} (реальная — не меньше 5 акций)",
        "",
        BACKTEST[p],
        "",
        S.stats_line("Тест всего", S.trade_stats(0, False, p)),
        "Сегодня (UTC): " + S.day_text(p),
    ]
    real = S.trade_stats(0, True, p)
    if real["bets"] or real["skipped"] or S.live(p):
        lines.append(S.stats_line("Реальные всего", real) + (f" (не купилось: {real['skipped']})" if real["skipped"] else ""))
    note = S._live_note.get(p) if hasattr(S, "_live_note") else None
    if S.live(p) and note and note.get("why"):
        lines.append(f"⚠️ Последняя реальная не пошла: {note['why']}")
    if p == "lock":
        from src import presign
        lines.append("Предподпись ордеров: " + presign.status_text(settings.LOCK_PRESIGN))
        lines += S.lock_lines()
    if p == "safe":
        from src import presign
        lines.append("Раньше 15 с до конца: " + _current("safe", "long"))
        lines.append("Предподпись ордеров: " + presign.status_text(settings.SAFE_PRESIGN))
        lines += S.safe_lines()
    if p == "follow":
        from src import follow
        lines.append("Размеры почерка: " + _follow_sizes())
        lines += follow.lines()
    if p == "imp":
        lines += S.live_cap_lines(p)
    if p in S.CHASE:
        lines.append("💰 Реальные — по: " + _current(p, "lcoins")
                     + "".join(f"; {a.upper()} — тест" for a in S.coins(p) if a not in S.live_coins(p)))
    if p in S.FAST:
        lines.append("🏃 Догон: " + _current(p, "chase"))
        if S.chase_on(p):
            from src import presign
            lines.append("Предподпись ордеров: " + presign.status_text(settings.IMP_PRESIGN if p == "imp"
                                                                        else settings.ETHC_PRESIGN))
        lines += S.imp_lines() if p == "imp" else S.ethc_lines(p=p)
    if p in S.QUICK:
        lines += S.quick_split_lines(p=p)
        lines.append("Цена Binance сейчас: " + ", ".join(
            f"{a.upper()} " + ("нет" if S.quick_age(a) is None else f"{S.quick_age(a):.1f} с назад") for a in S.coins(p)))
    if p in S.CHASE:
        lines += S.chase_compare_lines()
    if p == "followc":
        from src import chain_follow
        lines += chain_follow.lines()
    if p in ("lock", "safe"):
        note = chainlink_feed.gap_note(S.coins(p))           # v3.3.13: цену дают биржи — нужен зазор побольше
        if note:
            lines.append(note)
    if p in ("lock", "safe", "follow", "followc"):
        from src import flip_guard
        lines.append(flip_guard.line())
    if p == "ethv":
        lines.append("Только ETH: на BTC, SOL, XRP, BNB, DOGE, HYPE то же правило на архиве около нуля или в минусе.")
    if p in S.CHASE:
        lines.append("Только ETH и BTC — у них своя таблица «обычной» цены; другие монеты не проверял. 🏃, 🏃-2 и 🏃-3 друг "
                     "другу не мешают: у каждой своя ставка в окне; если две 🔴 по одной монете — в окне с сильным "
                     "рывком купят обе.")
    w = S.why_lines(p)
    if w:
        lines += ["Окна без ставки (с запуска, главные причины):"] + w
    lines += ["", ("Тест — по живому стакану через " + f"{settings.ETHC3_TEST_DELAY_MS / 1000:g} с после сигнала"
                   if p in S.QUICK else "Тест — по живому стакану")
              + ", с комиссией тейкера; реальные — только когда здесь 🔴 и бот в 🔴 LIVE."]
    return "\n".join(lines)


def strat_markup(p: str) -> InlineKeyboardMarkup:
    coins = [Btn(f"{a.upper()} {'✅' if a in S.coins(p) else '⏸'}", callback_data=f"c:{p}:{a}") for a in _assets(p)]
    mode, usd = runtime_state.get(f"{p}_mode"), runtime_state.get(f"{p}_stake")
    rows = [
        (Btn("✅ включена" if S.on(p) else "⏸ выключена", callback_data=f"t:{p}"),
         Btn("🔴 реально" if S.live(p) else "🧪 тест", callback_data=f"l:{p}")),
        tuple(coins[:4]), tuple(coins[4:]),
        tuple(Btn(_mark(mode == "usd" and _same(usd, v)) + f"${v:g}", callback_data=f"u:{p}:{v:g}")
              for v in STAKE_PRESETS[p]) + (Btn("✏️ $", callback_data=f"in:{p}:usd"),),
        tuple(Btn(_mark(mode == "pct" and _same(runtime_state.get(f"{p}_pct"), v)) + f"{v:g}% банка",
                  callback_data=f"q:{p}:{v:g}") for v in PCT_PRESETS.get(p, ()))
        + (Btn(_mark(mode == "pct") + f"✏️ % банка ({runtime_state.get(f'{p}_pct'):g}%)", callback_data=f"in:{p}:pct"),),
    ]
    params = [Btn(label, callback_data=f"in:{p}:{kind}") for kind, label in PARAMS[p]]
    rows += [tuple(params[i:i + PARAMS_PER_ROW]) for i in range(0, len(params), PARAMS_PER_ROW)]
    rows.append((Btn("🔄 Обновить", callback_data=f"s:{p}"), BACK))
    return _menu(*rows)


def confirm_strat_live_text(p: str) -> str:
    real = [a for a in S.coins(p) if S.live_coin_ok(p, a)]
    test = [a for a in S.coins(p) if a not in real]
    coins_txt = (", ".join(a.upper() for a in real) or "нет — ни одной монеты в «💰 Реал»") + (
        f" ({', '.join(a.upper() for a in test)} — только тест)" if test else "")
    lines = [f"⚠️ Включить реальные ставки {S.META[p]['name']}?", "",
             f"Монеты: {coins_txt}; ставка {S.stake_text(p)} (не меньше 5 акций).",
             f"Правило: {S.rule_text(p)}."]
    if p in S.CHASE:
        other = [q for q in S.CHASE if q != p and S.on(q) and S.live(q) and set(S.live_coins(q)) & set(real)]
        for q in other:
            lines.append(f"{S.META[q]['short']} тоже в реале по "
                         + ", ".join(a.upper() for a in S.live_coins(q) if a in real)
                         + ": в окне с сильным рывком купят обе — ставка двойная.")
    if p == "lock":
        lines.append("Ордера подписываются заранее (за ~25 с до конца окна), в момент сигнала — только отправка FAK по "
                     f"≤{runtime_state.get('lock_pmax'):.2f}. Каждая попытка — в файле lock_attempts (📤 Файлы).")
    if p == "safe":
        lines.append("Ордера подписываются заранее (BTC — за ~70 с до конца окна), в момент сигнала — только отправка FAK "
                     f"по ≤{runtime_state.get('safe_pmax'):.2f}. Не исполнилось — бот ждёт, пока условие снова выполнится "
                     f"(до {runtime_state.get('safe_tries')} ордеров за окно). Каждый ордер — в файле lock_attempts "
                     "(strategy = safe). Начни с $5 на 2–3 дня: проверить, как исполняется.")
    if p == "followc":
        lines.append("Его покупку бот видит в блокчейне через 1–3 с после сделки; ордер — FAK по "
                     f"≤{runtime_state.get('followc_pmax'):.2f} (готовый, если подписан для 👣 на ту же сумму, иначе "
                     "обычной отправкой). Начни с $5: сначала посмотреть на экране ⛓, сколько его сделок видно и как "
                     "быстро.")
    if runtime_state.get("dry_run"):
        lines.append("Бот сейчас в 🧪 DRY RUN — реальные пойдут после «🔴 Включить LIVE» в главном меню.")
    if not settings.POLY_PRIVATE_KEY:
        lines.append("Нет POLY_PRIVATE_KEY — реальных ордеров не будет, пока не добавишь ключ.")
    return "\n".join(lines)


# -------------------------------------------------------------- ввод ----

_OFF = ("нет", "без", "выкл", "off", "no")
_NUM = r"\d+(?:[.,]\d+)?"


def _numbers(text: str) -> list[float]:
    return [float(x.replace(",", ".")) for x in re.findall(_NUM, text or "")]


def parse_number(text: str, lo: float, hi: float, allow_off: bool = True) -> float:
    low = (text or "").strip().lower()
    if allow_off and any(low.startswith(w) for w in _OFF):
        return 0.0
    vals = _numbers(low)
    if len(vals) != 1:
        raise ValueError("нужно одно число")
    if not lo <= vals[0] <= hi:
        raise ValueError(f"{vals[0]:g} — вне пределов {lo:g}–{hi:g}")
    return vals[0]


def parse_range(text: str, lo: float, hi: float) -> tuple[float, float]:
    vals = _numbers(text)
    vals = [v / 100 if v > 1 else v for v in vals]
    if len(vals) != 2:
        raise ValueError("нужны две цены — например «0.55-0.72»")
    a, b = sorted(vals)
    if a < lo or b > hi:
        raise ValueError(f"цены вне {lo:.2f}–{hi:.2f}")
    return a, b


def parse_secs(text: str) -> list[int]:
    toks = re.findall(r"\d{1,2}:\d{2}|\d+", text or "")
    out = []
    for t in toks:
        if ":" in t:
            m, s = t.split(":")
            out.append(int(m) * 60 + int(s))
        else:
            out.append(int(t))
    return out


def _follow_sizes() -> str:
    from src import follow
    return follow.sizes_text()


def _flip_text() -> str:
    from src import flip_guard
    return flip_guard.settings_text()


def apply_input(p: str, kind: str, text: str) -> str:
    rs = runtime_state
    if kind == "usd":
        v = parse_number(text.replace("$", ""), *rs.STAKE_LIMITS, allow_off=False)
        rs.set(f"{p}_stake", v)
        rs.set(f"{p}_mode", "usd")
        return f"✅ Ставка {S.META[p]['short']}: ${v:g}."
    if kind == "pct":
        v = parse_number(text.replace("%", ""), *rs.PCT_LIMITS, allow_off=False)
        rs.set(f"{p}_pct", v)
        rs.set(f"{p}_mode", "pct")
        return f"✅ Ставка {S.META[p]['short']}: {S.stake_text(p)}."
    if (kind == "win" and p in ("ethv",) + S.CHASE) or (kind == "wineth" and p in S.QUICK):
        secs = parse_secs(text)
        if len(secs) != 2:
            raise ValueError("нужно два числа секунд — например «30-6»")
        hi, lo = max(secs), min(secs)
        lim = (6, 60) if p == "ethv" else (30, 120)
        if not (lim[0] <= lo < hi <= lim[1]):
            raise ValueError(f"секунды от {lim[0]} до {lim[1]}")
        k = f"{p}_eth" if kind == "wineth" else p
        rs.set(f"{k}_from", hi)
        rs.set(f"{k}_to", lo)
        coin = "" if p not in S.QUICK else " по ETH" if kind == "wineth" else " по BTC"
        return f"✅ Участок {S.META[p]['short']}{coin}: {hi}–{lo} с до конца."
    if p == "ethv" and kind == "edge":
        v = parse_number(text.replace("%", ""), 0, 50, allow_off=False)
        v = v / 100 if v >= 1 else v
        if not 0.01 <= v <= 0.5:
            raise ValueError("от 0.01 до 0.5")
        rs.set("ethv_edge", v)
        return f"✅ Перекос 🎯: ≥{rs.get('ethv_edge'):.2f}."
    if p in S.CHASE and kind == "pmax":
        v = parse_number(text, 0, 99, allow_off=False)
        v = v / 100 if v > 1 else v
        if not 0.1 <= v <= 0.95:
            raise ValueError("цена от 0.10 до 0.95")
        rs.set(f"{p}_pmax", v)
        return f"✅ Цена {S.META[p]['short']}: не дороже {rs.get(f'{p}_pmax'):.2f}."
    if p in S.CHASE and kind == "cross":
        v = parse_number(text.replace("%", "").replace("±", ""), 0, 1, allow_off=False)
        if not 0.01 <= v <= 0.4:
            raise ValueError("от 0.01 до 0.4 %")
        rs.set(f"{p}_cross", v)
        return f"✅ Отрыв {S.META[p]['short']}: ±{rs.get(f'{p}_cross'):g}%."
    if p in S.CHASE and kind == "lag":
        v = parse_number(text, 0, 50, allow_off=False)
        v = v / 100 if v >= 1 else v
        if not 0.02 <= v <= 0.5:
            raise ValueError("от 0.02 до 0.5")
        rs.set(f"{p}_lag", v)
        return f"✅ Отставание {S.META[p]['short']}: ≥{rs.get(f'{p}_lag'):.2f}."
    if kind == "win" and p == "imp":
        secs = parse_secs(text)
        if len(secs) != 2:
            raise ValueError("нужно два времени — например «3:40-1:00»")
        hi, lo = max(secs), min(secs)
        if not (5 <= lo < hi <= 295):
            raise ValueError("время от 0:05 до 4:55")
        rs.set(f"{p}_from", hi)
        rs.set(f"{p}_to", lo)
        return f"✅ Участок входа {S.META[p]['short']}: {S.mmss(hi)}–{S.mmss(lo)}."
    if kind == "win" and p == "lock":
        secs = parse_secs(text)
        if len(secs) != 2:
            raise ValueError("нужно два числа секунд — например «15-6»")
        hi, lo = max(secs), min(secs)
        if not (2 <= lo < hi <= 60):
            raise ValueError("секунды от 2 до 60")
        rs.set("lock_from", hi)
        rs.set("lock_to", lo)
        return f"✅ Участок входа 🔒: {hi}–{lo} с до конца."
    if p == "follow" and kind == "win":
        secs = parse_secs(text)
        if len(secs) != 2:
            raise ValueError("нужно два числа секунд — например «62-5»")
        hi, lo = max(secs), min(secs)
        if not (1 <= lo < hi <= 300):
            raise ValueError("секунды от 1 до 300")
        rs.set("follow_from", hi)
        rs.set("follow_to", lo)
        return f"✅ 👣 ловит его сделки за {hi}–{lo} с до конца."
    if p == "followc" and kind == "win":
        secs = parse_secs(text)
        if len(secs) != 2:
            raise ValueError("нужно два числа секунд — например «45-5»")
        hi, lo = max(secs), min(secs)
        if not (1 <= lo < hi <= 300):
            raise ValueError("секунды от 1 до 300")
        rs.set("followc_from", hi)
        rs.set("followc_to", lo)
        return f"✅ ⛓ берёт его покупки за {hi}–{lo} с до конца."
    if p == "followc" and kind == "lead":
        t = text.strip().lower()
        if t not in ("да", "нет", "yes", "no", "1", "0", "вкл", "выкл"):
            raise ValueError("ответь «да» или «нет»")
        rs.set("followc_lead", t in ("да", "yes", "1", "вкл"))
        return "✅ ⛓: " + ("только когда его сторона — лидер по формуле." if rs.get("followc_lead") else "без условия лидера.")
    if p == "followc" and kind == "skip":
        t = text.strip().lower()
        if t not in ("да", "нет", "yes", "no", "1", "0", "вкл", "выкл"):
            raise ValueError("ответь «да» или «нет»")
        rs.set("followc_skip", t in ("да", "yes", "1", "вкл"))
        return "✅ ⛓: " + (f"пропускаю окно, если его первая покупка за {rs.get('follow_skip_to')}–"
                           f"{rs.get('follow_skip_from')} с." if rs.get("followc_skip") else "ставлю и за 20–35 с до конца.")
    if p == "g" and kind == "flip":
        low = text.strip().lower()
        if any(low.startswith(w) for w in _OFF):
            rs.set("flip_on", False)
            return "✅ 🛡 Переворот выключен."
        vals = _numbers(low)
        if len(vals) > 2:
            raise ValueError("«да», «да 5 1.15» или «нет»")
        if vals:
            gap = vals[0] / 100 if vals[0] >= 1 else vals[0]
            if not 0.01 <= gap <= 0.5:
                raise ValueError("порог — от 1 до 50 центов")
            rs.set("flip_gap", gap)
        if len(vals) == 2:
            if not 1.0 <= vals[1] <= 1.9:
                raise ValueError("пара — от 1.00 до 1.90")
            rs.set("flip_pair", vals[1])
        rs.set("flip_on", True)
        return "✅ 🛡 Переворот: " + _flip_text() + "."
    if p == "follow" and kind == "sizes":
        if text.strip().lower() in ("авто", "auto", "а"):
            rs.set("follow_auto", True)
            return f"✅ Размеры 👣 — авто (сейчас: {_follow_sizes()})."
        vals = [float(x) for x in text.replace(";", ",").replace(" ", ",").split(",") if x.strip()]
        if not vals or any(v <= 0 or v > 100000 for v in vals):
            raise ValueError("нужны положительные числа через запятую")
        rs.set("follow_sizes", ",".join(f"{v:g}" for v in vals))
        rs.set("follow_auto", False)
        return f"✅ Размеры его почерка (вручную, авто выключено): {rs.get('follow_sizes')}."
    if p == "follow" and kind == "lead":
        t = text.strip().lower()
        if t not in ("да", "нет", "yes", "no", "1", "0", "вкл", "выкл"):
            raise ValueError("ответь «да» или «нет»")
        rs.set("follow_lead", t in ("да", "yes", "1", "вкл"))
        return "✅ 👣: " + ("только когда его сторона — лидер по формуле." if rs.get("follow_lead") else "без условия лидера.")
    if p == "follow" and kind == "tf":
        got = [x.strip() for x in text.replace(" ", ",").split(",") if x.strip()]
        if not got or any(x not in ("5m", "15m") for x in got):
            raise ValueError("«5m,15m», «5m» или «15m»")
        rs.set("follow_tf", ",".join(sorted(set(got), key=("5m", "15m").index)))
        return f"✅ 👣 рынки: {rs.get('follow_tf')}."
    if p == "follow" and kind == "split":
        low = text.strip().lower()
        if any(low.startswith(w) for w in _OFF):
            rs.set("follow_split", False)
            return "✅ 🪜 Без деления: ставка сразу всей суммой."
        vals = _numbers(low)
        if len(vals) == 3:
            frm, first, wait = vals
        elif len(vals) == 2:
            frm, (first, wait) = rs.get("follow_split_from"), vals
        else:
            raise ValueError("например «25% 8» (доля сразу и через сколько секунд остаток) или «55 25% 8»")
        first = first * 100 if first <= 1 else first
        if not 0 <= frm <= 300 or not 5 <= first <= 95 or not 1 <= wait <= 30:
            raise ValueError("порог 0–300 с, доля 5–95%, ожидание 1–30 с")
        rs.set("follow_split_from", frm)
        rs.set("follow_split_first", first)
        rs.set("follow_split_wait", wait)
        rs.set("follow_split", True)
        return f"✅ 🪜 {_current('follow', 'split')}."
    if p == "follow" and kind == "skip":
        low = text.strip().lower()
        if any(low.startswith(w) for w in _OFF) or low in ("0", "0-0"):
            rs.set("follow_skip_from", 0)
            rs.set("follow_skip_to", 0)
            return "✅ ⏭ Без пропуска: ставим при любом времени сигнала в окне 👣."
        secs = parse_secs(text)
        if len(secs) != 2:
            raise ValueError("нужно два числа секунд — например «20-35», или «нет»")
        hi, lo = max(secs), min(secs)
        if not (0 <= lo < hi <= 300):
            raise ValueError("секунды от 0 до 300, первое меньше второго")
        rs.set("follow_skip_from", hi)
        rs.set("follow_skip_to", lo)
        return f"✅ ⏭ {_current('follow', 'skip')}."
    if p == "follow" and kind == "hedge":
        low = text.strip().lower()
        word = (re.findall(r"[a-zа-яё]+", low) or [""])[0]
        if word in rs.HEDGE_MODES["off"] or any(low.startswith(w) for w in _OFF):
            rs.set("follow_hedge", "off")
            return "✅ 🛡 Хедж выключен."
        if word not in rs.HEDGE_MODES["on"] + rs.HEDGE_MODES["test"]:
            raise ValueError("«тест», «да» или «нет» (можно с числами: «да 1.25 0.05»)")
        vals = _numbers(low)
        if vals:
            if len(vals) != 2:
                raise ValueError("числа — порог запаса в σ и цена другой стороны, например «тест 1.25 0.05»")
            z, q = vals
            q = q / 100 if q >= 1 else q
            if not 0.1 <= z <= 3 or not 0.01 <= q <= 0.5:
                raise ValueError("запас 0.1–3 σ, цена другой стороны 0.01–0.50")
            rs.set("follow_hedge_z", z)
            rs.set("follow_hedge_max", q)
        rs.set("follow_hedge", word)
        return f"✅ 🛡 Хедж — {_current('follow', 'hedge')}."
    if p == "safe" and kind == "rules":
        rs.set("safe_rules", text)
        return f"✅ Пороги 🛡: {S.safe_rules_text()}."
    if p == "safe" and kind == "long":
        low = text.strip().lower()
        if any(low.startswith(w) for w in _OFF):
            rs.set("safe_long", "")
            return "✅ 🛡 всем монетам — только за 6–15 с до конца."
        got = [x.strip() for x in low.replace(" ", ",").split(",") if x.strip()]
        bad = [x for x in got if x not in settings.ASSETS]
        if not got or bad:
            raise ValueError("монеты через запятую из: " + ", ".join(settings.ASSETS))
        rs.set("safe_long", got)
        return f"✅ 🛡 раньше 15 с до конца: {_current('safe', 'long')}."
    if p == "safe" and kind == "tries":
        rs.set("safe_tries", int(parse_number(text, 1, 10, allow_off=False)))
        return f"✅ Ордеров 🛡 за окно: {rs.get('safe_tries')}."
    if p == "safe" and kind == "fast":
        t = text.strip().lower()
        if t not in ("да", "нет", "yes", "no", "1", "0", "вкл", "выкл"):
            raise ValueError("ответь «да» или «нет»")
        rs.set("safe_fast", t in ("да", "yes", "1", "вкл"))
        return "✅ 🛡 проверка быстрыми биржами: " + ("да." if rs.get("safe_fast") else "нет (только Chainlink).")
    if p == "lock" and kind == "gap":
        rs.set("lock_gap", parse_number(text.replace("%", ""), 0, 1))
        return "✅ Зазор 🔒: " + (f"≥{rs.get('lock_gap'):g}%." if rs.get("lock_gap") else "без условия.")
    if p == "lock" and kind == "tries":
        v = parse_number(text, 1, 5, allow_off=False)
        rs.set("lock_tries", int(v))
        return f"✅ Попыток 🔒 за окно: {rs.get('lock_tries')}."
    if kind == "price" and p in ("imp", "lock", "follow", "followc", "safe", "ethv"):
        a, b = parse_range(text, *rs.PRICE_LIMITS)
        rs.set(f"{p}_pmin", a)
        rs.set(f"{p}_pmax", b)
        return f"✅ Цена {S.META[p]['short']}: {a:.2f}–{b:.2f}."
    if p == "imp" and kind == "live":
        low = (text or "").strip().lower()
        if any(low.startswith(w) for w in ("нет", "как тест", "выкл", "off", "no")):
            rs.set("imp_live_pmax", rs.PRICE_LIMITS[1])
        else:
            v = parse_number(low.replace(",", "."), 0.05, 99, allow_off=False)
            v = v / 100 if v > 1 else v                          # «70» — в центах
            if not rs.PRICE_LIMITS[0] <= v <= rs.PRICE_LIMITS[1]:
                raise ValueError(f"{v:g} — вне пределов {rs.PRICE_LIMITS[0]:g}–{rs.PRICE_LIMITS[1]:g}")
            rs.set("imp_live_pmax", v)
        cap = S.live_cap("imp")
        return ("✅ ⚡ реальные: " + (f"только до {cap:.2f}, тест — до {rs.get('imp_pmax'):.2f}."
                                      if cap < rs.get("imp_pmax") - 1e-9 else "по тому же диапазону, что и тест."))
    if p in S.CHASE and kind == "lcoins":
        low = (text or "").strip().lower()
        short = S.META[p]["short"]
        if any(low.startswith(w) for w in ("нет", "никак", "выкл", "off", "no")):
            rs.set(f"{p}_live_coins", "")
            return f"✅ {short}: реальных ставок нет ни по одной монете — только тест."
        words = [w for w in low.replace(",", " ").replace(";", " ").split() if w]
        bad = [w for w in words if w not in rs.CHASE_ASSETS]
        if not words or bad:
            raise ValueError("монеты: eth, btc — например «eth» или «eth,btc», или «нет»")
        rs.set(f"{p}_live_coins", ",".join(dict.fromkeys(words)))
        test = [a.upper() for a in S.coins(p) if a not in S.live_coins(p)]
        return (f"✅ {short} реальные — по " + ", ".join(a.upper() for a in S.live_coins(p))
                + (f"; {', '.join(test)} — только тест." if test else "."))
    if p in S.FAST and kind == "chase":
        t = text.strip().lower()
        if t not in ("да", "нет", "yes", "no", "1", "0", "вкл", "выкл"):
            raise ValueError("ответь «да» или «нет»")
        rs.set(f"{p}_chase", t in ("да", "yes", "1", "вкл"))
        icon = "⚡" if p == "imp" else f"{S.META[p]['short']}:"
        return f"✅ {icon} 🏃 Догон: " + (f"реальный ордер сразу с потолком {S.live_cap(p):.2f}." if rs.get(f"{p}_chase")
                                         else "выключен — ордер по цене сигнала + 1¢.")
    if p == "imp" and kind == "atr":
        rs.set("imp_atr", parse_number(text.replace("ATR", "").replace("atr", ""), 0, 20))
        return f"✅ Отрыв ⚡: ≥{rs.get('imp_atr'):g} ATR."
    if p == "imp" and kind == "mom":
        rs.set("imp_mom", parse_number(text.replace("%", ""), 0, 5))
        return f"✅ Ход ⚡: ≥{rs.get('imp_mom'):g}% за 20 с."
    if p == "g" and kind == "stop":
        rs.set("stop", parse_number(text.replace("$", ""), 0, 100000))
        return "✅ Дневной стоп: " + (f"−${rs.get('stop'):g}." if rs.get("stop") else "выключен.")
    if p == "g" and kind == "bank":
        rs.set("bank_manual", parse_number(text.replace("$", ""), 0, 1_000_000))
        return "✅ Банк вручную: " + (f"${rs.get('bank_manual'):g}." if rs.get("bank_manual") else "не задан.")
    raise ValueError("неизвестная настройка")


def prompt_text(p: str, kind: str, head: str = "") -> str:
    key = (p, kind) if (p, kind) in PROMPTS else ("all", kind)
    return ((head + "\n\n") if head else "") + PROMPTS[key] + f"\nСейчас: {_current(p, kind)}."


def _back_for(p: str) -> str:
    return p if p in ("g", "gh") else f"s:{p}"


def gh_text(head: str = "") -> str:
    from src import gh_hunt
    lines = ([head, ""] if head else []) + [
        "🔎 Боты на GitHub",
        "Ищу чужих ботов для рынков Up/Down по коду (`updown-5m`, поток Chainlink Polymarket, ордера CLOB и т.п.) — "
        "так находятся и спрятанные репозитории без README. Итог — zip со списком: перешли его Claude, он скачает "
        "репозитории, проверит на подвох и прогонит их правила по нашим архивам. Только чтение, ~15–30 минут.",
        f"Токен GitHub: {gh_hunt.token_source()}",
    ]
    st = gh_hunt.status_text()
    if st:
        lines.append(st)
    return "\n".join(lines)


def gh_markup() -> InlineKeyboardMarkup:
    from src import gh_hunt
    rows = []
    if not gh_hunt.running():
        if gh_hunt.token():
            rows.append((Btn("▶️ Начать поиск", callback_data="ghs"),))
        rows.append((Btn("✏️ Ввести токен" if not gh_hunt.token() else "✏️ Другой токен", callback_data="in:gh:token"),))
    rows.append((Btn("🔄 Обновить", callback_data="gh"), BACK))
    return _menu(*rows)


def handle_text(text: str, deleted: bool | None = None) -> tuple[str, InlineKeyboardMarkup]:
    """Ответ на сообщение. Токен GitHub принимается в любой момент (не только после «✏️ Ввести токен»);
    deleted — удалось ли уже удалить сообщение с ним из чата (None — не пробовали)."""
    from src import gh_hunt
    tok = gh_hunt.find_token(text)
    if tok:
        _await["kind"] = None
        gh_hunt.set_token(tok)
        head = ("✅ Токен GitHub принят, держу только в памяти до перезапуска. "
                + ("Сообщение с ним удалил из чата. " if deleted else
                   "⚠️ Сообщение с токеном удалить не смог — удали его сам. " if deleted is False else ""))
        try:
            head += gh_hunt.start()
        except RuntimeError:                       # нет цикла asyncio (так бывает только в тестах)
            head += "Нажми «▶️ Начать поиск»."
        return gh_text(head), gh_markup()
    kind = _await.get("kind")
    if not kind:
        return main_text(), main_markup()
    p, k = kind
    if p == "gh":
        return (prompt_text(p, k, "⚠️ Не похоже на токен GitHub (ghp_… или github_pat_…). Попробуй ещё раз или "
                                  "нажми «Отмена»."), _menu((Btn("❌ Отмена", callback_data="gh"),)))
    try:
        head = apply_input(p, k, text)
    except ValueError as exc:
        return (prompt_text(p, k, f"⚠️ Не понял: {exc}. Попробуй ещё раз или нажми «Отмена»."),
                _menu((Btn("❌ Отмена", callback_data=_back_for(p)),)))
    _await["kind"] = None
    if p == "g":
        return general_text(head), general_markup()
    return strat_text(p, head), strat_markup(p)


# ----------------------------------------------------------- общие ----

def general_text(head: str = "") -> str:
    b, src = S.bank()
    stop = float(runtime_state.get("stop") or 0)
    lines = ([head, ""] if head else []) + [
        "⚙️ Общие настройки",
        f"Режим: {S.mode_text()}",
        f"Дневной стоп реальных (все стратегии вместе): " + (f"−${stop:g}" if stop > 0 else "выключен")
        + f"; сегодня реальные {S.today_live_pnl():+.2f} $",
        (f"Банк для ставок в %: ${b:.2f} ({src})" if b is not None else f"Банк для ставок в %: {src}")
        + (f"; вручную ${runtime_state.get('bank_manual'):g}" if runtime_state.get("bank_manual") else ""),
        f"Ключ кошелька: {'есть' if settings.POLY_PRIVATE_KEY else 'нет — только тест'}",
        f"🛡 Переворот (реальные 🔒/🛡/👣/⛓): {_flip_text()}",
    ]
    from src import health
    lines += chainlink_feed.price_lines()
    lines += health.lines(10)
    lim = int(settings.BOOK_MAX_LAG_MS or 0)
    lines.append((f"Входы ⚡ 🎯 🏃 🔒 🛡 — только если стакан отстаёт от биржи не больше {lim / 1000:g} с"
                  if lim > 0 else "Проверка опоздания ленты перед входом выключена (BOOK_MAX_LAG_MS=0)")
                 + (f"; переподключение, если лента опаздывает больше {settings.BOOK_LAG_RECONNECT_MS / 1000:g} с "
                    f"дольше {settings.BOOK_LAG_RECONNECT_SEC:g} с" if settings.BOOK_LAG_RECONNECT_MS else "") + ".")
    if storage.DB_SWITCHED:
        lines.append(db_switched_text())
    elif storage.DB_WAS_NEW:
        lines.append("⚠️ База создана при этом запуске. Если бот уже работал — подключи постоянный том на /app/data, "
                     "иначе каждый деплой стирает настройки и историю.")
    return "\n".join(lines)


def db_switched_text() -> str:
    old, new, why = storage.DB_SWITCHED
    return (f"⚠️ В {old} лежит база другого бота ({why}) — её не трогаю. Моя база: {new}. Чтобы так и осталось, можно "
            f"задать переменную DB_PATH={new}.")


def general_markup() -> InlineKeyboardMarkup:
    stop = float(runtime_state.get("stop") or 0)
    return _menu(
        tuple(Btn(_mark(_same(stop, v)) + (f"стоп ${v:g}" if v else "без стопа"), callback_data=f"gs:{v:g}")
              for v in STOP_PRESETS) + (Btn("✏️ стоп", callback_data="in:g:stop"),),
        (Btn("✏️ банк вручную", callback_data="in:g:bank"), Btn("🛡 Переворот", callback_data="in:g:flip")),
        (Btn("🔄 Обновить", callback_data="g"), BACK),
    )


# --------------------------------------------------------- статистика ----

def stats_text() -> str:
    now = time.time()
    day = int(now // 86400) * 86400
    lines = ["📊 Статистика (тест — по живому стакану)"]
    for p in S.ORDER:
        lines += ["", S.META[p]["name"] + (" (выключена)" if not S.on(p) else "")]
        lines.append("  " + S.stats_line("Тест всего", S.trade_stats(0, False, p)))
        lines.append("  " + S.stats_line("Тест сегодня", S.trade_stats(day, False, p)))
        for a in _assets(p):
            st = S.trade_stats(0, False, p, a)
            if st["bets"]:
                lines.append("    " + S.stats_line(a.upper(), st))
        real = S.trade_stats(0, True, p)
        if real["bets"] or real["skipped"]:
            lines.append("  " + S.stats_line("Реальные всего", real))
            lines.append("  " + S.stats_line("Реальные сегодня", S.trade_stats(day, True, p)))
        if p == "lock":
            lines += ["  " + x for x in S.lock_lines()]
        if p == "safe":
            lines += ["  " + x for x in S.safe_lines()]
        if p == "imp":
            lines += ["  " + x for x in S.imp_lines()]
        if p in S.CHASE:
            lines += ["  " + x for x in S.ethc_lines(p=p)]
        if p == "follow":
            from src import follow
            lines += ["  " + x for x in follow.lines()]
        if p == "followc":
            from src import chain_follow
            lines += ["  " + x for x in chain_follow.lines()]
    from src import fastfeed, hf
    lines += ["", windows.status_line(), fastfeed.status_line()
              + f"; записано концов окон BTC за сутки: {hf.storage.hf_count(time.time() - 86400)}"]
    return "\n".join(lines)


# ------------------------------------------------------------ кнопки ----

def _float(s: str) -> float | None:
    try:
        return float(s)
    except ValueError:
        return None


async def handle(data: str) -> tuple[str, InlineKeyboardMarkup]:
    parts = data.split(":")
    cmd = parts[0]
    if cmd == "in" and len(parts) == 3 and (parts[1] in S.META or parts[1] in ("g", "gh")):
        p, kind = parts[1], parts[2]
        if (p, kind) in PROMPTS or (p in S.META and kind in ("usd", "pct")):
            _await["kind"] = (p, kind)
            return prompt_text(p, kind), _menu((Btn("❌ Отмена", callback_data=_back_for(p)),))
    _await["kind"] = None
    if cmd == "s" and len(parts) == 2 and parts[1] in S.META:
        return strat_text(parts[1]), strat_markup(parts[1])
    if cmd in ("t", "l", "ly", "c", "u", "q") and len(parts) >= 2 and parts[1] in S.META:
        p, head = parts[1], ""
        if cmd == "t":
            runtime_state.set(f"{p}_on", not S.on(p))
            head = f"{S.META[p]['name']}: " + ("✅ включена." if S.on(p) else "⏸ выключена — ни тестовых, ни реальных.")
        elif cmd == "l":
            if not S.live(p):
                return confirm_strat_live_text(p), _menu((Btn("✅ Да, реально", callback_data=f"ly:{p}"),
                                                          Btn("❌ Отмена", callback_data=f"s:{p}")))
            runtime_state.set(f"{p}_live", False)
            head = f"{S.META[p]['name']}: 🧪 только тест."
        elif cmd == "ly" and not S.live(p):
            runtime_state.set(f"{p}_live", True)
            head = f"{S.META[p]['name']}: 🔴 реально" + (" — пойдут после «🔴 Включить LIVE»." if runtime_state.get("dry_run")
                                                          else ".")
        elif cmd == "c" and len(parts) == 3 and parts[2] in _assets(p):
            now_on = runtime_state.toggle_coin(p, parts[2])
            head = f"{parts[2].upper()}: {'✅ включена' if now_on else '⏸ выключена'} в {S.META[p]['short']}."
        elif cmd == "u" and len(parts) == 3:
            v = _float(parts[2])
            if v is not None and any(_same(v, x) for x in STAKE_PRESETS[p]):
                runtime_state.set(f"{p}_stake", v)
                runtime_state.set(f"{p}_mode", "usd")
                head = f"✅ Ставка {S.META[p]['short']}: ${v:g}."
        elif cmd == "q" and len(parts) == 3:
            v = _float(parts[2])
            if v is not None and any(_same(v, x) for x in PCT_PRESETS.get(p, ())):
                runtime_state.set(f"{p}_pct", v)
                runtime_state.set(f"{p}_mode", "pct")
                head = f"✅ Ставка {S.META[p]['short']}: {S.stake_text(p)}."
        return strat_text(p, head), strat_markup(p)
    if cmd == "st":
        return stats_text(), _menu((Btn("🔄 Обновить", callback_data="st"), BACK))
    if cmd == "gh":
        return gh_text(), gh_markup()
    if cmd == "ghs":
        from src import gh_hunt
        return gh_text(gh_hunt.start() if gh_hunt.token() else "❌ Сначала введи токен."), gh_markup()
    if cmd == "fx":
        from src import reporting
        n = await reporting.send_all()
        return (f"📤 Отправил файлов: {n}." if n else "📤 Пока нечего отправлять.") + "\n\n" + main_text(), main_markup()
    if cmd == "g":
        return general_text(), general_markup()
    if cmd == "gs" and len(parts) == 2:
        v = _float(parts[1])
        if v is not None and any(_same(v, x) for x in STOP_PRESETS):
            runtime_state.set("stop", v)
        return general_text("✅ Дневной стоп: " + (f"−${v:g}." if v else "выключен.")), general_markup()
    if cmd == "lv":
        if runtime_state.get("dry_run"):
            if not settings.POLY_PRIVATE_KEY:
                return NO_KEY_TEXT, main_markup()
            return confirm_live_text(), _menu((Btn("✅ Да, LIVE", callback_data="lvy"), Btn("❌ Отмена", callback_data="m")))
        runtime_state.set("dry_run", True)
        return "🧪 DRY RUN — реальных ордеров нет.\n\n" + main_text(), main_markup()
    if cmd == "lvy":
        if not settings.POLY_PRIVATE_KEY:
            return NO_KEY_TEXT, main_markup()
        runtime_state.set("dry_run", False)
        return "🔴 LIVE включён.\n\n" + main_text(), main_markup()
    return main_text(), main_markup()


# ----------------------------------------------------------- Telegram ----

def _owner_chat_id() -> int | None:
    try:
        return int(str(settings.TELEGRAM_CHAT_ID).strip())
    except (TypeError, ValueError):
        return None


def _is_owner(update: Update) -> bool:
    owner = _owner_chat_id()
    if owner is None:
        return True
    chat = getattr(update, "effective_chat", None)
    return chat is not None and getattr(chat, "id", None) == owner


async def _cmd_menu(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not _is_owner(update):
        return
    _await["kind"] = None
    await update.message.reply_text(_fit(main_text()), reply_markup=main_markup())


async def _cmd_stats(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not _is_owner(update):
        return
    await update.message.reply_text(_fit(stats_text()))


async def _on_text(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not _is_owner(update) or update.message is None:
        return
    from src import gh_hunt
    raw = update.message.text or ""
    deleted = None
    if gh_hunt.find_token(raw):                 # токен GitHub в чате не оставляем: сначала удаляем сообщение
        try:
            await update.message.delete()
            deleted = True
        except Exception as exc:  # noqa: BLE001
            deleted = False
            log.warning("не удалось удалить сообщение с токеном: %s", type(exc).__name__)
    text, markup = handle_text(raw, deleted)
    await context.bot.send_message(chat_id=update.effective_chat.id, text=_fit(text), reply_markup=markup)


async def _on_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    query = update.callback_query
    await query.answer()
    if not _is_owner(update):
        return
    text, markup = await handle(query.data or "m")
    try:
        await query.edit_message_text(_fit(text), reply_markup=markup)
    except Exception as exc:  # noqa: BLE001 — повторное нажатие той же кнопки: «message is not modified»
        if "not modified" not in str(exc).lower():
            raise


def build_app() -> Application:
    global _app
    _app = Application.builder().token(settings.TELEGRAM_BOT_TOKEN).build()
    for name in ("start", "menu", "status"):
        _app.add_handler(CommandHandler(name, _cmd_menu))
    _app.add_handler(CommandHandler("stats", _cmd_stats))
    _app.add_handler(CallbackQueryHandler(_on_callback))
    _app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND, _on_text))
    _app.add_error_handler(_on_error)
    return _app


async def _on_error(update, context) -> None:
    """Ошибка в обработчике кнопки или команды — не молчим: пишем её в чат (и в лог)."""
    err = getattr(context, "error", None)
    log.warning("Telegram: ошибка обработки: %s", err, exc_info=err)
    try:
        chat = getattr(update, "effective_chat", None)
        if chat is not None and _is_owner(update):
            await context.bot.send_message(chat_id=chat.id, text=_fit(f"⚠️ Ошибка бота: {err}"))
    except Exception:  # noqa: BLE001
        pass


def startup_text(forced_dry: bool = False) -> str:
    lines = ["🤖 Бот стратегий запущен.", "Режим: " + S.mode_text()] + [strat_line(p) for p in S.ORDER]
    if forced_dry:
        lines.append("⚠️ Был сохранён LIVE, но POLY_PRIVATE_KEY не задан — откатил в DRY RUN.")
    if storage.DB_SWITCHED:
        lines.append(db_switched_text())
    elif storage.DB_WAS_NEW:
        lines.append(f"⚠️ База создана заново ({settings.DB_PATH}). Если бот уже работал — данные не сохраняются между "
                     "деплоями: подключи постоянный том (Persistent Storage) на /app/data.")
    lines.append("/menu — управление, /stats — статистика.")
    return "\n".join(lines)


async def notify(text: str) -> None:
    if not settings.TELEGRAM_BOT_TOKEN or not settings.TELEGRAM_CHAT_ID or _app is None:
        return
    await _app.bot.send_message(chat_id=settings.TELEGRAM_CHAT_ID, text=_fit(text))


async def send_document(path: str, caption: str | None) -> None:
    if not settings.TELEGRAM_BOT_TOKEN or not settings.TELEGRAM_CHAT_ID or _app is None:
        return
    with open(path, "rb") as f:
        await _app.bot.send_document(chat_id=settings.TELEGRAM_CHAT_ID, document=f, caption=caption)
