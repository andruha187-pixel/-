"""
Конфигурация бота стратегий. Все настройки — из переменных окружения; ключи не хардкодим.

Бот торгует стратегии на рынках Up/Down Polymarket (разобраны по кошелькам из сканера и проверены на архиве
20.10–12.12):
  🛡 Сейф 5m         — лидер по формуле Polymarket, когда запас до переворота огромный (Z по времени до конца);
  ⚡ Импульс 5m      — сильный ход цены при ещё дешёвой ведущей стороне (0.55–0.72) — покупаем её;
  🔒 Замок 5m        — за 15–6 с до конца исход почти заперт средней ценой (формула Polymarket) — лидер по ≤0.98;
  👣 След 5m/15m     — сделка «почерка» кошелька hanbaoji888 в потоке рынка — та же сторона по ≤0.99;
  🎯 Недооценка ETH  — за 30–6 с до конца лидер ETH стоит 0.71–0.95, а по архиву выигрывает чаще (тест);
  🏃 Погоня ETH      — за 90–30 с прогноз ETH пересёк ±0.053% от страйка, рынок дешевле обычного (тест).
↩️ Откат 5m и 🕓 Фаворит 4h убраны (12.12): старые их ставки остаются в истории и файлах.
Всё ниже — только стартовые значения: дальше настройки меняются кнопками в Telegram и хранятся в базе.
"""
import os
from dataclasses import dataclass, field
from dotenv import load_dotenv

load_dotenv()


def _get_bool(name: str, default: bool) -> bool:
    val = os.getenv(name)
    if val is None:
        return default
    return val.strip().lower() in ("1", "true", "yes", "on")


def _get_float(name: str, default: float) -> float:
    val = os.getenv(name)
    return float(val) if val else default


def _get_int(name: str, default: int) -> int:
    val = os.getenv(name)
    return int(val) if val else default


def _coins(raw: str) -> list:
    return [a.strip().lower() for a in (raw or "").split(",") if a.strip()]


@dataclass
class Settings:
    # --- Монеты: окна 5m пишутся по всем ASSETS (архив для подбора), ставки — по монетам стратегий ---
    ASSETS: list = field(default_factory=lambda: _coins(os.getenv("ASSETS", "btc,eth,sol,xrp,bnb,doge,hype")))
    ASSETS_4H: list = field(default_factory=lambda: _coins(os.getenv("ASSETS_4H", "btc,eth,sol,xrp")))

    # --- Режим: true — только тест (реальных ордеров нет ни у одной стратегии); LIVE включается кнопкой ---
    DRY_RUN: bool = _get_bool("DRY_RUN", True)
    # Дневной стоп реальных ставок (все стратегии вместе), USDC; 0 — без стопа
    STOP_USDC: float = _get_float("STOP_USDC", 50.0)
    # Банк для ставок в % — если баланс кошелька не читается (0 — не задан)
    BANK_USDC: float = _get_float("BANK_USDC", 0.0)

    # --- ⚡ Импульс 5m ---
    IMP_ON: bool = _get_bool("IMP_ON", True)
    IMP_LIVE: bool = _get_bool("IMP_LIVE", False)
    IMP_COINS: str = os.getenv("IMP_COINS", "btc,eth,bnb,hype")
    IMP_FROM_SEC: int = _get_int("IMP_FROM_SEC", 220)        # секунд до конца окна: с …
    IMP_TO_SEC: int = _get_int("IMP_TO_SEC", 60)             # … до
    IMP_MIN_PRICE: float = _get_float("IMP_MIN_PRICE", 0.55)
    IMP_MAX_PRICE: float = _get_float("IMP_MAX_PRICE", 0.72)
    # Потолок цены для РЕАЛЬНЫХ ставок ⚡ (v3.3.5); тест ставит по всему диапазону IMP_MIN–IMP_MAX_PRICE, чтобы было видно,
    # стоит ли поднимать потолок. Тест 10–15.12: до 0.70 — 47 ставок, 85% выигрышей (для нуля нужно 64%), +33% на
    # ставку; 0.71–0.72 — 22 ставки, 77% (нужно 72%), +7%, 5 из 12 проигрышей.
    IMP_LIVE_MAX_PRICE: float = _get_float("IMP_LIVE_MAX_PRICE", 0.70)
    IMP_MIN_ATR: float = _get_float("IMP_MIN_ATR", 1.5)       # отрыв от страйка, ATR
    IMP_MOM_PCT: float = _get_float("IMP_MOM_PCT", 0.03)      # ход за IMP_MOM_SEC в сторону ставки, %
    IMP_MOM_SEC: int = _get_int("IMP_MOM_SEC", 20)
    IMP_STAKE_USDC: float = _get_float("IMP_STAKE_USDC", 5.0)
    IMP_STAKE_PCT: float = _get_float("IMP_STAKE_PCT", 0.0)   # > 0 — ставка в % банка
    # v3.3.6 — ⚡ покупает быстрее. Разбор реальных 15–17.12: из 42 попыток исполнилось 14; до 0.70 — 2 из 17, остальные
    # 15 выиграли бы в 80% случаев (цена убегает за 1–4 с: 0.62 → 0.76 → 0.89); исполнялись в основном худшие ставки.
    IMP_POLL_MS: int = _get_int("IMP_POLL_MS", 100)            # на участке входа — проверка каждые N мс и по каждому
                                                               # изменению стакана (было — раз в секунду)
    IMP_CHASE: bool = _get_bool("IMP_CHASE", True)             # 🏃 Догон: реальный ордер сразу с потолком «💰 Реал до»,
                                                               # а не ask сигнала + 1¢ (на архиве вход по 0.65–0.70 — +13%)
    IMP_PRESIGN: bool = _get_bool("IMP_PRESIGN", True)         # готовые (подписанные заранее) ордера — при 🏃 Догоне
    IMP_PRESIGN_N: int = _get_int("IMP_PRESIGN_N", 2)          # готовых ордеров на каждую сторону окна
    IMP_PRESIGN_LEAD_SEC: int = _get_int("IMP_PRESIGN_LEAD_SEC", 10)   # подписать за столько с до участка входа
    IMP_WARM_EVERY_SEC: int = _get_int("IMP_WARM_EVERY_SEC", 20)       # на участке — держать соединение с биржей тёплым

    # --- 🔒 Замок 5m (как кошелёк hanbaoji888): последние секунды окна, исход уже почти «заперт» средней ценой ---
    # Polymarket решает 5m так: средняя Chainlink за последние 60 с окна против средней за 60 с до старта. За
    # LOCK_FROM_SEC–LOCK_TO_SEC до конца бот считает это сам (большая часть средней уже набрана) и покупает лидера,
    # если его ask LOCK_MIN_PRICE–LOCK_MAX_PRICE. Это гонка скорости: ордера подписываем заранее, в момент сигнала —
    # только отправка.
    LOCK_ON: bool = _get_bool("LOCK_ON", True)
    LOCK_LIVE: bool = _get_bool("LOCK_LIVE", False)
    LOCK_COINS: str = os.getenv("LOCK_COINS", "btc")       # ETH с чистыми ценами архива: 373 ставки, 12 проигрышей, −0.1%
    LOCK_FROM_SEC: int = _get_int("LOCK_FROM_SEC", 15)        # секунд до конца окна: с …
    LOCK_TO_SEC: int = _get_int("LOCK_TO_SEC", 6)             # … до
    LOCK_MIN_PRICE: float = _get_float("LOCK_MIN_PRICE", 0.95)
    LOCK_MAX_PRICE: float = _get_float("LOCK_MAX_PRICE", 0.98)  # он же потолок ордера; 0.99 — «крошки», исчезают за доли с
    LOCK_MIN_GAP_PCT: float = _get_float("LOCK_MIN_GAP_PCT", 0.0)  # прогноз итога дальше от страйка хотя бы на, %
    LOCK_STAKE_USDC: float = _get_float("LOCK_STAKE_USDC", 5.0)    # меньше 5 акций биржа не берёт → не меньше ~$5
    LOCK_STAKE_PCT: float = _get_float("LOCK_STAKE_PCT", 0.0)
    LOCK_MAX_TRIES: int = _get_int("LOCK_MAX_TRIES", 3)       # попыток купить за окно (не исполнилось — снова)
    LOCK_PRESIGN: bool = _get_bool("LOCK_PRESIGN", True)      # подписывать ордера заранее
    LOCK_PRESIGN_LEAD_SEC: int = _get_int("LOCK_PRESIGN_LEAD_SEC", 10)  # за столько с до участка входа (ордер свежий)
    LOCK_WARM_SEC: int = _get_int("LOCK_WARM_SEC", 4)         # «разогреть» соединение с биржей за столько с (0 — нет)
    LOCK_POLL_MS: int = _get_int("LOCK_POLL_MS", 50)          # опрос на участке входа (плюс сразу по каждому изменению стакана)
    LOCK_CL_MAX_AGE_SEC: float = _get_float("LOCK_CL_MAX_AGE_SEC", 3.0)   # цена Chainlink не старше
    LOCK_BOOK_MAX_AGE_MS: int = _get_int("LOCK_BOOK_MAX_AGE_MS", 30000)   # стакан без обновлений не дольше (как у других)

    # --- 👣 След (кошелёк hanbaoji888): сделки «его почерка» в потоке рынка → та же сторона ---
    FOLLOW_ON: bool = _get_bool("FOLLOW_ON", True)
    FOLLOW_LIVE: bool = _get_bool("FOLLOW_LIVE", False)
    FOLLOW_COINS: str = os.getenv("FOLLOW_COINS", "btc")
    FOLLOW_TF: str = os.getenv("FOLLOW_TF", "5m,15m")
    FOLLOW_FROM_SEC: int = _get_int("FOLLOW_FROM_SEC", 62)      # секунд до конца окна: с …
    FOLLOW_TO_SEC: int = _get_int("FOLLOW_TO_SEC", 5)          # … до
    FOLLOW_MIN_PRICE: float = _get_float("FOLLOW_MIN_PRICE", 0.95)
    FOLLOW_MAX_PRICE: float = _get_float("FOLLOW_MAX_PRICE", 0.99)
    # v3.3: запасной список — только его размеры. 50/75 он не ставит: разбор 15.12 — 370 из 453 сигналов были чужими
    # сделками по 50 акций / на $50, а 5 раз он сам стоял против нас (все 5 — проигрыши, −$189)
    FOLLOW_SIZES: str = os.getenv("FOLLOW_SIZES", "80,81,120")   # акций или $ (80 акций / на $80) — запасной список
    FOLLOW_AUTO: bool = _get_bool("FOLLOW_AUTO", True)          # размеры — сами из его последних сделок
    FOLLOW_LEARN_LAST: int = _get_int("FOLLOW_LEARN_LAST", 60)  # по скольким его последним сделкам
    FOLLOW_LEARN_HOURS: int = _get_int("FOLLOW_LEARN_HOURS", 48)  # … и не старше
    FOLLOW_LEARN_MIN_COUNT: int = _get_int("FOLLOW_LEARN_MIN_COUNT", 3)  # размер считаем его, если встретился ≥ раз
    FOLLOW_LEARN_MIN_TRADES: int = _get_int("FOLLOW_LEARN_MIN_TRADES", 8)  # меньше сделок — запасной список
    FOLLOW_LEARN_MIN_SIZE: int = _get_int("FOLLOW_LEARN_MIN_SIZE", 20)  # мелочь (5, 10) за почерк не берём
    FOLLOW_SIZE_TOL: float = _get_float("FOLLOW_SIZE_TOL", 0.25)
    FOLLOW_NEED_LEADER: bool = _get_bool("FOLLOW_NEED_LEADER", True)  # сторона = лидер по формуле Polymarket
    FOLLOW_STAKE_USDC: float = _get_float("FOLLOW_STAKE_USDC", 5.0)
    FOLLOW_STAKE_PCT: float = _get_float("FOLLOW_STAKE_PCT", 0.0)
    FOLLOW_WALLET: str = os.getenv("FOLLOW_WALLET", "0xb41f5e590f7b80e1a1bb034016fe88a2e7c527fa")
    FOLLOW_POLL_SEC: int = _get_int("FOLLOW_POLL_SEC", 10)      # история его сделок (data-api) — раз в
    FOLLOW_CONFIRM_WAIT_SEC: int = _get_int("FOLLOW_CONFIRM_WAIT_SEC", 600)  # не нашлось в истории за — «не он»
    # 🛡 Защита 👣 (разбор 11.12: оба проигрыша — входы за ~60 с, до начала 60-секундной средней; стоп «на половине» хуже)
    # 🪜 Частями: сигнал за ≥FOLLOW_SPLIT_FROM_SEC с до конца — сразу FOLLOW_SPLIT_FIRST_PCT % ставки, остаток через
    # FOLLOW_SPLIT_WAIT_SEC с, если цена ещё в коридоре 👣 и лидер по формуле тот же
    FOLLOW_SPLIT: bool = _get_bool("FOLLOW_SPLIT", True)
    FOLLOW_SPLIT_FROM_SEC: int = _get_int("FOLLOW_SPLIT_FROM_SEC", 50)   # v2.8: было 55 — проигрыш 11.12 пришёл за 54.99 с
    # v2.9: было 25%. Сразу — только «разведка» в 5 акций (~$5): первая часть за ≥50 с сама по себе в минусе (архив
    # 20.10–09.12: каждые +5% доли сразу — хуже в обеих половинах), весь доход — в остатке после проверки через 10 с.
    # 263 живых сигнала 10–12.12 при $80: 25% → +$175, «разведка» → +$205; вместе с ⏭ пропуском: +$225, минусы
    # −$25 вместо −$180, худшая ставка −$5 вместо −$80
    FOLLOW_SPLIT_FIRST_PCT: float = _get_float("FOLLOW_SPLIT_FIRST_PCT", 5.0)
    FOLLOW_SPLIT_WAIT_SEC: float = _get_float("FOLLOW_SPLIT_WAIT_SEC", 10.0)  # развороты — через 2–7 с, 6 с уже мало
    # ⏭ Пропуск (v2.9): первый сигнал в окне пришёл за FOLLOW_SKIP_TO_SEC…FOLLOW_SKIP_FROM_SEC с до конца — окно не
    # ставим вовсе. Поздно делить (остаток попал бы в последние секунды), рано для «замка»: архив 20.10–09.12 —
    # 871 такой вход, −1.1% (5m) и −2.0% (15m) на ставку, в минусе обе половины периода и с задержкой 2 с; повторный
    # вход в том же окне ближе к концу — тоже минус (−1.2%). Проигрыш 12.12 05:14 (−$79.5) — сигнал за 32.8 с.
    # 0 и 0 — выключено
    FOLLOW_SKIP_FROM_SEC: int = _get_int("FOLLOW_SKIP_FROM_SEC", 35)
    FOLLOW_SKIP_TO_SEC: int = _get_int("FOLLOW_SKIP_TO_SEC", 20)
    # 🛡 Хедж: запас прогноза итоговой средней по быстрым ценам бирж < FOLLOW_HEDGE_Z σ оставшегося разброса, а другая
    # сторона ещё ≤ FOLLOW_HEDGE_MAX_PRICE — купить её на столько же акций (проигрыш → ~0, ложная тревога ≤5¢ на акцию).
    # v2.8: по умолчанию выключен (off): прогон кода по 171 сигналу — с хеджем итог хуже при любых настройках; test —
    # только в тест-ставках, on — и в реальных
    FOLLOW_HEDGE: str = os.getenv("FOLLOW_HEDGE", "off")
    FOLLOW_HEDGE_Z: float = _get_float("FOLLOW_HEDGE_Z", 1.25)
    FOLLOW_HEDGE_MAX_PRICE: float = _get_float("FOLLOW_HEDGE_MAX_PRICE", 0.05)
    FOLLOW_HEDGE_TO_SEC: float = _get_float("FOLLOW_HEDGE_TO_SEC", 3.0)      # в последние секунды не хеджируем
    FOLLOW_BASIS_SEC: float = _get_float("FOLLOW_BASIS_SEC", 15.0)          # разрыв биржа − Chainlink: среднее за
    FOLLOW_WATCH_MS: int = _get_int("FOLLOW_WATCH_MS", 200)                 # как часто смотреть открытые ставки 👣
    # ⚡ Скорость 👣 (v2.8): реальные ордера шли 485 мс в медиане, 11% — дольше секунды, и чем дольше, тем дороже покупка
    # (до +0.9¢ на акцию). Готовые (предподписанные) ордера, как у 🔒 (~280 мс), и «тёплое» соединение с биржей.
    FOLLOW_PRESIGN: bool = _get_bool("FOLLOW_PRESIGN", True)
    FOLLOW_PRESIGN_LEAD_SEC: int = _get_int("FOLLOW_PRESIGN_LEAD_SEC", 10)   # подписать за столько с до участка сигналов
    FOLLOW_WARM_EVERY_SEC: int = _get_int("FOLLOW_WARM_EVERY_SEC", 20)      # на участке — лёгкий запрос раз в N с (0 — нет)

    # --- ⛓ След-блокчейн (v3.3): те же входы кошелька, но узнаём о них из блокчейна Polygon, а не по «почерку» ---
    # Его сделка — событие OrderFilled биржи Polymarket (maker = его кошелёк). Разбор 15.12: время его сделки в истории
    # (блок) отстаёт от потока биржи на 0.6 с в медиане (95% — до 1.5 с), а публичная история — на ~3 мин. Подписка на
    # события кошелька по WebSocket узла Polygon: публичный узел без ключа по умолчанию; надёжнее — свой (Alchemy и т. п.):
    # POLYGON_WS_URL=wss://polygon-mainnet.g.alchemy.com/v2/<ключ>. Тест и реальные ставки — отдельно от 👣.
    FOLLOWC_ON: bool = _get_bool("FOLLOWC_ON", True)
    FOLLOWC_LIVE: bool = _get_bool("FOLLOWC_LIVE", False)
    FOLLOWC_COINS: str = os.getenv("FOLLOWC_COINS", "btc")
    FOLLOWC_FROM_SEC: int = _get_int("FOLLOWC_FROM_SEC", 45)    # его покупка за столько с до конца и ближе (разбор 15.12:
    FOLLOWC_TO_SEC: int = _get_int("FOLLOWC_TO_SEC", 5)         # все 4 проигрыша 👣 после смены — входы за 48–54 с)
    FOLLOWC_MIN_PRICE: float = _get_float("FOLLOWC_MIN_PRICE", 0.95)
    FOLLOWC_MAX_PRICE: float = _get_float("FOLLOWC_MAX_PRICE", 0.98)   # он же потолок нашего ордера
    FOLLOWC_NEED_LEADER: bool = _get_bool("FOLLOWC_NEED_LEADER", True)
    # ⏭ Пропуск окна, если его первая покупка за 20–35 с до конца (участок — как у 👣). У ⛓ по умолчанию выключен: правило
    # выведено на архиве по замене его сделок («первое касание ask лидера 0.95–0.99»), а по его настоящим сделкам
    # 09–15.12 (BTC 5m, первая покупка в участке ⛓ по 0.95–0.98) за 20–35 с — 38 окон, 0 проигрышей, +2.5% на ставку
    # (35–45 с: 21 окно, +2.8%; 5–20 с: 29 окон, +2.5%).
    FOLLOWC_SKIP: bool = _get_bool("FOLLOWC_SKIP", False)
    FOLLOWC_STAKE_USDC: float = _get_float("FOLLOWC_STAKE_USDC", 5.0)
    FOLLOWC_STAKE_PCT: float = _get_float("FOLLOWC_STAKE_PCT", 0.0)
    POLYGON_WS_URL: str = os.getenv("POLYGON_WS_URL", "wss://polygon-bor-rpc.publicnode.com")
    # HTTP-адрес того же узла — для проверки при подключении и сверки (квитанции сделок). Пусто — из POLYGON_WS_URL
    # (wss:// → https://, путь с ключом тот же).
    POLYGON_RPC_URL: str = os.getenv("POLYGON_RPC_URL", "")
    # Биржи Polymarket на Polygon. Первая — через неё идут крипто-рынки Up/Down 5m/15m: 15.12 все 15 проверенных его
    # сделок (09–15.12) — событие OrderFilled этого контракта, а в v3.3 его в списке не было, и ⛓ их не видела. Дальше —
    # CTF Exchange V2 и Neg Risk V2 из документации (с 28.04.2026) и старые V1. Публичный узел требует список адресов в
    # фильтре («по всем контрактам» не даёт), поэтому если биржа снова сменит контракт, его найдёт сверка с историей
    # (CHAIN_AUDIT_SEC) — добавит сама и переподпишется.
    CHAIN_EXCHANGES: str = os.getenv(
        "CHAIN_EXCHANGES",
        "0xe3333700ca9d93003f00f0f71f8515005f6c00aa,"
        "0xE111180000d2663C0091e4f400237545B87B996B,0xe2222d279d744050d28e00520010520000310F59,"
        "0x4bFb41d5B3570DeFd03C39a9A4D8dE6Bd8B8982E,0xC5d563A36AE78145C45a50134d48A1215220f80a")
    CHAIN_HEARTBEAT_SEC: int = _get_int("CHAIN_HEARTBEAT_SEC", 15)   # раз в N с — номер блока (связь жива?)
    CHAIN_STALE_SEC: int = _get_int("CHAIN_STALE_SEC", 60)           # ответов нет дольше — переподключиться
    # При подключении: его сделки за последние N мин тем же фильтром (без ставок) — сразу видно, что ⛓ его видит. Он
    # торгует раз в 30–60 мин, поэтому 2 ч; больше ~150 мин не берём — узлы ограничивают диапазон блоков (9000).
    CHAIN_CHECK_MIN: int = _get_int("CHAIN_CHECK_MIN", 120)
    CHAIN_AUDIT_SEC: int = _get_int("CHAIN_AUDIT_SEC", 300)          # раз в N с: история сделок ↔ блокчейн (0 — нет)
    # ⚡ Страховка подписки (v3.3.2). 15.12 подписка на publicnode не принесла ни одной из 3 его сделок, хотя соединение
    # было живо (номер блока шёл), а проверка тем же фильтром их находила: бесплатный узел молча теряет подписку. Поэтому
    # в зоне ставок (за followc_from+10 … followc_to−1 с до конца окна) бот ещё и сам спрашивает новые блоки тем же
    # фильтром (eth_getLogs по HTTP) — что нашлось раньше подписки, сразу идёт в работу. Вне зоны опроса нет.
    # Раз в N с в зоне ставок (0 — без опроса); один HTTP-запрос пакетом. Замер 15.12 при 2 с: опрос находил событие
    # на 3.0 с позже подписки (медиана; 90% — до 5 с) — поэтому 1 с.
    CHAIN_POLL_SEC: float = _get_float("CHAIN_POLL_SEC", 1.0)
    CHAIN_HEAD_STALE_SEC: int = _get_int("CHAIN_HEAD_STALE_SEC", 30)   # новых блоков по подписке нет N с — переподключение
    CHAIN_SUB_GRACE_SEC: int = _get_int("CHAIN_SUB_GRACE_SEC", 10)     # опрос нашёл, подписка за N с не принесла — переподписка
    # Подписка с его кошельком молчит по 30–60 мин (он торгует редко) — узел мог её «забыть». Раз в N с бот оформляет
    # новую на том же соединении, потом снимает старую (без разрыва; одно событие решается один раз). 0 — не обновлять.
    CHAIN_RESUB_SEC: int = _get_int("CHAIN_RESUB_SEC", 240)

    # --- 🛡 Переворот (v3.3): реальная покупка исполнилась намного дешевле сигнала — рынок перевернулся, пока ордер шёл ---
    # 12.12 18:29: 🔒 сигнал по 0.96, BTC за ~1 с прыгнул на $31, ордер исполнился по 0.53 → −$30.6. Если цена покупки
    # ниже ask сигнала на ≥ FLIP_GAP, сразу покупаем другую сторону на столько же акций — но только пока пара (наша цена
    # + её) не дороже FLIP_MAX_PAIR: проигрыш тогда ≤ (пара − 1) на акцию. Другая сторона уже дорогая — не хеджируем
    # (это зафиксировало бы почти всю потерю, а так остаётся шанс). Только реальные ставки (в тесте переворотов нет).
    FLIP_ON: bool = _get_bool("FLIP_ON", True)
    FLIP_GAP: float = _get_float("FLIP_GAP", 0.05)
    FLIP_MAX_PAIR: float = _get_float("FLIP_MAX_PAIR", 1.15)

    # --- 🛡 Сейф 5m (разбор 12.12: «сделки, которые не проигрывают») ---
    # Лидер по формуле Polymarket, когда запас до переворота огромный. Z = |прогноз итоговой средней − средняя до старта|
    # ÷ разброс итоговой средней на оставшееся время (σ — по 2-секундным приращениям Chainlink за последние 60 с).
    # Порог растёт с временем до конца — SAFE_RULES «до N с : Z≥M»: за 6–10 с нужен Z≥3, 10–15 с — 4, 15–20 с — 6,
    # 20–62 с — 12. Архив 20.10–12.12 (53 дня): BTC 154 ставки, ETH за 6–15 с — 44, ни одного проигрыша, +2.7% на
    # ставку (обе половины архива, с задержкой входа 2 с — тоже 0). Дальше SAFE_SHORT_SEC с до конца — только монеты
    # SAFE_LONG_COINS (у ETH там 1 проигрыш на 36 при Z 15.7). На XRP/BNB/HYPE тот же фильтр проигрывал — не включать.
    SAFE_ON: bool = _get_bool("SAFE_ON", True)
    SAFE_LIVE: bool = _get_bool("SAFE_LIVE", False)
    SAFE_COINS: str = os.getenv("SAFE_COINS", "btc,eth")
    SAFE_LONG_COINS: str = os.getenv("SAFE_LONG_COINS", "btc")
    SAFE_SHORT_SEC: int = _get_int("SAFE_SHORT_SEC", 15)       # остальным монетам — только за столько с до конца и ближе
    SAFE_RULES: str = os.getenv("SAFE_RULES", "10:3,15:4,20:6,62:12")
    SAFE_TO_SEC: int = _get_int("SAFE_TO_SEC", 6)              # позже не входим
    # 13.12: в архиве цены лежат как float32 (0.95 → 0.9499999, 0.99 → 0.9900001), и разбор незаметно не брал входы ровно
    # по 0.95 и 0.99. С чистыми ценами (как вживую) 0.95–0.99 дало 4 проигрыша (BTC по 0.99, ETH по 0.95), 0.96–0.98 — 0.
    SAFE_MIN_PRICE: float = _get_float("SAFE_MIN_PRICE", 0.96)
    SAFE_MAX_PRICE: float = _get_float("SAFE_MAX_PRICE", 0.98)  # он же потолок ордера
    # BTC: запас не ниже порога и по быстрым ценам бирж (Binance + Coinbase опережают Chainlink на 1–2 с): рывок против
    # нас, которого Chainlink ещё не видит, — не входим
    SAFE_FAST: bool = _get_bool("SAFE_FAST", True)
    SAFE_STAKE_USDC: float = _get_float("SAFE_STAKE_USDC", 5.0)
    SAFE_STAKE_PCT: float = _get_float("SAFE_STAKE_PCT", 0.0)
    SAFE_MAX_ORDERS: int = _get_int("SAFE_MAX_ORDERS", 3)      # ордеров за окно: не исполнилось или исполнилось частично —
                                                               # снова, когда условие опять выполнено (до конца участка)
    SAFE_PRESIGN: bool = _get_bool("SAFE_PRESIGN", True)       # подписывать ордера заранее (как у 🔒)
    SAFE_PRESIGN_LEAD_SEC: int = _get_int("SAFE_PRESIGN_LEAD_SEC", 10)
    SAFE_WARM_EVERY_SEC: int = _get_int("SAFE_WARM_EVERY_SEC", 20)  # на участке — держать соединение с биржей тёплым

    # --- 🎯 Недооценка ETH 5m (разбор 13.12, только тест) ---
    # За ETHV_FROM_SEC–ETHV_TO_SEC до конца лидер ETH (по формуле Polymarket) стоит ETHV_MIN–ETHV_MAX_PRICE, а по
    # архиву при таком запасе Z и времени до конца он выигрывает чаще, чем стоит, на ≥ ETHV_EDGE. Таблица «как часто
    # лидер реально выигрывал» — src/eth_tables.py (весь архив ETH 20.10–12.12). Архив, проверка вне выборки: ~15
    # ставок в день, выигрыш 86% при цене 0.83, +3.2% на ставку; вход на 2 с позже — +2.4%, на 4 с — ноль. На других
    # монетах то же правило около нуля или в минусе — поэтому только ETH.
    ETHV_ON: bool = _get_bool("ETHV_ON", True)
    ETHV_LIVE: bool = _get_bool("ETHV_LIVE", False)
    ETHV_FROM_SEC: int = _get_int("ETHV_FROM_SEC", 30)
    ETHV_TO_SEC: int = _get_int("ETHV_TO_SEC", 6)
    ETHV_MIN_PRICE: float = _get_float("ETHV_MIN_PRICE", 0.71)   # ровно 0.70 в разбор не входило (на архиве хуже)
    ETHV_MAX_PRICE: float = _get_float("ETHV_MAX_PRICE", 0.95)
    ETHV_EDGE: float = _get_float("ETHV_EDGE", 0.05)
    ETHV_STAKE_USDC: float = _get_float("ETHV_STAKE_USDC", 5.0)
    ETHV_STAKE_PCT: float = _get_float("ETHV_STAKE_PCT", 0.0)

    # --- 🏃 Погоня ETH 5m (идея открытого бота doge-8 «Prob Chase», только тест) ---
    # За ETHC_FROM_SEC–ETHC_TO_SEC до конца прогноз итоговой средней ETH пересёк ±ETHC_CROSS_PCT % от страйка, а
    # цена этой стороны ≤ ETHC_MAX_PRICE и ниже её «обычной» цены при таком отрыве и времени (медиана по архиву) на
    # ≥ ETHC_LAG. Архив, вне выборки: ~2 ставки в день, выигрыш 60% при цене 0.56, +12% на ставку (и с задержкой 2 с),
    # но ставок мало — пока это только гипотеза.
    ETHC_ON: bool = _get_bool("ETHC_ON", True)
    ETHC_LIVE: bool = _get_bool("ETHC_LIVE", False)
    # v3.3.8: и BTC (своя таблица «обычной» цены по архиву BTC). Честный архив (20.10–12.12, лента бота свежая): ±0.053%
    # — ETH 1.9 ставки в день, 60%, +12% на ставку; BTC 1.5 в день, 62%, +19% (через 2 с — ноль). С 14.12 лента
    # опаздывает на секунды — свежие цифры архива и теста завышены. Реальные — только по монетам ETHC_LIVE_COINS (ETH).
    ETHC_COINS: str = os.getenv("ETHC_COINS", "eth,btc")
    ETHC_LIVE_COINS: str = os.getenv("ETHC_LIVE_COINS", "eth")
    ETHC_FROM_SEC: int = _get_int("ETHC_FROM_SEC", 90)
    ETHC_TO_SEC: int = _get_int("ETHC_TO_SEC", 30)
    ETHC_CROSS_PCT: float = _get_float("ETHC_CROSS_PCT", 0.053)
    ETHC_LAG: float = _get_float("ETHC_LAG", 0.10)
    ETHC_MAX_PRICE: float = _get_float("ETHC_MAX_PRICE", 0.65)
    ETHC_STAKE_USDC: float = _get_float("ETHC_STAKE_USDC", 5.0)
    ETHC_STAKE_PCT: float = _get_float("ETHC_STAKE_PCT", 0.0)
    # v3.3.7 — 🏃 покупает быстрее, как ⚡ (v3.3.6). Тест 14–17.12: 35 ставок, 91% выигрышей при цене 0.53; цена после
    # сигнала убегает за 2–4 с (0.10 → 0.67, 0.52 → 0.90): вход через 2 с — купилось бы 26 из 35, через 4 с — 18.
    ETHC_POLL_MS: int = _get_int("ETHC_POLL_MS", 100)          # на участке — каждые N мс и по каждому изменению стакана
    ETHC_CHASE: bool = _get_bool("ETHC_CHASE", True)           # 🏃 Догон: реальный ордер сразу с потолком «💲 Цена до»
    ETHC_PRESIGN: bool = _get_bool("ETHC_PRESIGN", True)       # готовые ордера (при Догоне)
    ETHC_PRESIGN_N: int = _get_int("ETHC_PRESIGN_N", 2)
    ETHC_PRESIGN_LEAD_SEC: int = _get_int("ETHC_PRESIGN_LEAD_SEC", 10)
    ETHC_WARM_EVERY_SEC: int = _get_int("ETHC_WARM_EVERY_SEC", 20)
    # --- 🏃 Погоня-2 (ethc2, v3.3.10) — то же правило с порогом ±0.04%, отдельная стратегия: своя «одна ставка на
    # окно», свой тест/реал, ставка и монеты; с 🏃 Погоней друг другу не мешают (в окне с сильным рывком могут купить
    # обе). Окно, цена, отставание и быстрый вход по умолчанию — как у 🏃 (ETHC_*). Честный архив 20.10–12.12
    # (2 половины): ETH — 3.7 ставки в день, 64%, +14% на ставку (+9% через 2 с); BTC — 3.0 в день, 63%, +16% (через
    # 2 с — около нуля); порог подобран по тем же данным. Реал выключен, пока не включишь.
    ETHC2_ON: bool = _get_bool("ETHC2_ON", True)
    ETHC2_LIVE: bool = _get_bool("ETHC2_LIVE", False)
    ETHC2_COINS: str = os.getenv("ETHC2_COINS", "eth,btc")
    ETHC2_LIVE_COINS: str = os.getenv("ETHC2_LIVE_COINS", "eth")
    ETHC2_CROSS_PCT: float = _get_float("ETHC2_CROSS_PCT", 0.04)
    ETHC2_STAKE_USDC: float = _get_float("ETHC2_STAKE_USDC", 5.0)
    ETHC2_STAKE_PCT: float = _get_float("ETHC2_STAKE_PCT", 0.0)
    # --- 🏃 Погоня-3 (ethc3, v3.3.14) — то же правило, но по спотовой цене Binance прямо сейчас (🏃 и 🏃-2 видят цену с той
    # задержкой ~2 с, с которой приходил Chainlink). Отдельная стратегия, только тест, пока не включишь реал. Архив
    # 20.10–30.11 и 18–21.12 (время пересечения — по каждой сделке Binance, покупка — по стакану через 0.2–0.8 с): порог
    # ±0.04% — BTC за 118–30 с: 124 покупки, 76% выигрышей при цене 0.54, +49 ±11% на ставку (без цен ниже 0.30 — +38%);
    # ETH за 90–30 с: 40 покупок, 72% при 0.56, +32 ±14%, раньше 90 с у ETH — около нуля. Та же покупка через ~2 с (так
    # видят цену 🏃 и 🏃-2): BTC +19 ±24%. У 58% сигналов BTC и 75% ETH цена за эти доли секунды успевает уйти — поэтому
    # тест покупает не по цене сигнала, а по стакану через ETHC3_TEST_DELAY_MS (реальный ордер идёт ~180 мс, наш стакан
    # отстаёт на ~25 мс; с запасом).
    ETHC3_ON: bool = _get_bool("ETHC3_ON", True)
    ETHC3_LIVE: bool = _get_bool("ETHC3_LIVE", False)
    ETHC3_COINS: str = os.getenv("ETHC3_COINS", "eth,btc")
    ETHC3_LIVE_COINS: str = os.getenv("ETHC3_LIVE_COINS", "eth,btc")
    ETHC3_FROM_SEC: int = _get_int("ETHC3_FROM_SEC", 118)
    ETHC3_TO_SEC: int = _get_int("ETHC3_TO_SEC", 30)
    ETHC3_ETH_FROM_SEC: int = _get_int("ETHC3_ETH_FROM_SEC", 90)
    ETHC3_ETH_TO_SEC: int = _get_int("ETHC3_ETH_TO_SEC", 30)
    ETHC3_CROSS_PCT: float = _get_float("ETHC3_CROSS_PCT", 0.04)
    ETHC3_LAG: float = _get_float("ETHC3_LAG", 0.10)
    ETHC3_MAX_PRICE: float = _get_float("ETHC3_MAX_PRICE", 0.65)
    ETHC3_STAKE_USDC: float = _get_float("ETHC3_STAKE_USDC", 5.0)
    ETHC3_STAKE_PCT: float = _get_float("ETHC3_STAKE_PCT", 0.0)
    ETHC3_TEST_DELAY_MS: int = _get_int("ETHC3_TEST_DELAY_MS", 250)       # тест покупает по стакану через столько
    ETHC3_PRICE_MAX_AGE_MS: int = _get_int("ETHC3_PRICE_MAX_AGE_MS", 1500)   # цена Binance старше — не входим
    ETHC3_MAX_LAG_MS: int = _get_int("ETHC3_MAX_LAG_MS", 300)     # стакан отстаёт от биржи больше — не входим (решают доли с)

    # --- 🧮 Запас, 🧮 Запас-2, 🪂 Просадка и 🏃 Погоня-4 (v3.3.15, src/zapas.py): BTC и ETH, окна 5m. Запас — во сколько
    # раз прогноз отрыва итога от страйка больше обычного хода цены за оставшееся время (σ по секундным ценам Binance за
    # 1 мин, 5 мин и час, src/volfeed.py). Разбор 24.12, вход через 0.25–2 с после сигнала, комиссия учтена.
    # 🧮 (≥2.25): за 45–5 с, лидер 0.95–0.99 — 984 входа за 20.10–24.12, 4 разворота, +1.1% на ставку, все 7 отрезков в плюсе.
    # 🧮-2 (≥2.0): ставок вчетверо больше; на настоящем стакане 28.11–23.12 — 651 вход, 1 разворот, +1.3%, но до 16.11 полоса
    # 2.0–2.25 давала ноль — поэтому отдельной стратегией.
    ZAP_ON: bool = _get_bool("ZAP_ON", True)
    ZAP_LIVE: bool = _get_bool("ZAP_LIVE", False)
    ZAP_Z: float = _get_float("ZAP_Z", 2.25)
    ZAP2_ON: bool = _get_bool("ZAP2_ON", True)
    ZAP2_LIVE: bool = _get_bool("ZAP2_LIVE", False)
    ZAP2_Z: float = _get_float("ZAP2_Z", 2.0)
    ZAP_COINS: str = os.getenv("ZAP_COINS", "btc,eth")         # дальше — стартовые значения обеих
    ZAP_FROM_SEC: int = _get_int("ZAP_FROM_SEC", 45)
    ZAP_TO_SEC: int = _get_int("ZAP_TO_SEC", 5)
    ZAP_MIN_PRICE: float = _get_float("ZAP_MIN_PRICE", 0.95)
    ZAP_MAX_PRICE: float = _get_float("ZAP_MAX_PRICE", 0.99)
    ZAP_STAKE_USDC: float = _get_float("ZAP_STAKE_USDC", 5.0)
    ZAP_STAKE_PCT: float = _get_float("ZAP_STAKE_PCT", 0.0)
    # ➕ докупка, пока цена держится: за ≤25 с до конца при запасе ≥2.25 — 138 случаев на архиве, ни одного разворота, +2%
    ZAP_ADD_PCT: float = _get_float("ZAP_ADD_PCT", 50.0)       # % ставки 🧮; 0 — не докупать
    ZAP_ADD_SEC: int = _get_int("ZAP_ADD_SEC", 25)
    ZAP_ADD_Z: float = _get_float("ZAP_ADD_Z", 2.25)
    # 🪂: запас ≥1, а лидер всего 0.40–0.80, за 60–4 с. BTC 28.11–23.12, настоящий стакан: 146 покупок, 93%, +30% на ставку;
    # после 18.12 (новый движок) — 26, 85%, +17%. ETH слабее (+8 ±6%) — реальные по умолчанию только BTC. Запас ушёл в минус —
    # такая же покупка теряет 20–50%, поэтому просадку без запаса не трогаем.
    DIP_ON: bool = _get_bool("DIP_ON", True)
    DIP_LIVE: bool = _get_bool("DIP_LIVE", False)
    DIP_COINS: str = os.getenv("DIP_COINS", "btc,eth")
    DIP_LIVE_COINS: str = os.getenv("DIP_LIVE_COINS", "btc")
    DIP_FROM_SEC: int = _get_int("DIP_FROM_SEC", 60)
    DIP_TO_SEC: int = _get_int("DIP_TO_SEC", 4)
    DIP_MIN_PRICE: float = _get_float("DIP_MIN_PRICE", 0.40)
    DIP_MAX_PRICE: float = _get_float("DIP_MAX_PRICE", 0.80)
    DIP_Z: float = _get_float("DIP_Z", 1.0)
    # 🏃-4: то же правило раньше последней минуты (285–61 с), только BTC: 28.11–23.12 — 754 входа, 85% при цене 0.75, +12.5 ±2%
    # на ставку, 22 дня из 24 в плюсе; с 18.12 — 83 входа, +14 ±5%; вторая независимая запись стакана — 589 входов, +13 ±2%
    ETHC4_ON: bool = _get_bool("ETHC4_ON", True)
    ETHC4_LIVE: bool = _get_bool("ETHC4_LIVE", False)
    ETHC4_COINS: str = os.getenv("ETHC4_COINS", "btc")
    ETHC4_LIVE_COINS: str = os.getenv("ETHC4_LIVE_COINS", "btc")
    ETHC4_FROM_SEC: int = _get_int("ETHC4_FROM_SEC", 285)
    ETHC4_TO_SEC: int = _get_int("ETHC4_TO_SEC", 61)
    DIP_STAKE_USDC: float = _get_float("DIP_STAKE_USDC", 5.0)
    DIP_STAKE_PCT: float = _get_float("DIP_STAKE_PCT", 0.0)
    # 🛑 стоп по запасу (не по цене: стоп на 0.80 срабатывал зря 20 раз из 21): лидер по расчёту сменился — другая сторона
    # на столько же акций, пока она не дороже ZAP_STOP_MAX
    ZAP_STOP: bool = _get_bool("ZAP_STOP", True)
    ZAP_STOP_Z: float = _get_float("ZAP_STOP_Z", -0.25)
    DIP_STOP: bool = _get_bool("DIP_STOP", True)
    DIP_STOP_Z: float = _get_float("DIP_STOP_Z", -0.25)
    ZAP_STOP_MAX: float = _get_float("ZAP_STOP_MAX", 0.95)
    # 🛑 — только в последние N с: у 🏃-4 раньше он прибыль съедал (с 18.12: +14% → +5% на ставку), а в последнюю минуту
    # помогает (за 28.11–23.12: +12.5% → +14%, разброс меньше)
    ZAP_STOP_FROM_SEC: int = _get_int("ZAP_STOP_FROM_SEC", 60)
    ZAP_MIN_GAP_PCT: float = _get_float("ZAP_MIN_GAP_PCT", 0.01)   # ближе к страйку ошибка цены бирж может поменять сторону

    # --- 🔎 Поиск чужих ботов на GitHub (кнопка в «📤 Файлы»). Токен — classic, без галочек; можно и прислать боту ---
    GITHUB_TOKEN: str = os.getenv("GITHUB_TOKEN", "")

    # --- 🔁 Запись (архив для разбора): путь 5m всех монет, стакан следующего окна до открытия, путь 4h ---
    REC_FROM_SEC: int = _get_int("REC_FROM_SEC", 270)
    REC_TO_SEC: int = _get_int("REC_TO_SEC", 5)
    REC_STEP_SEC: float = _get_float("REC_STEP_SEC", 2.0)
    REC_PRE_SEC: int = _get_int("REC_PRE_SEC", 250)            # стакан следующего окна — за столько с до открытия
    REC4H_FROM_SEC: int = _get_int("REC4H_FROM_SEC", 2700)     # путь 4h — за 45 мин до конца
    REC4H_STEP_SEC: float = _get_float("REC4H_STEP_SEC", 10.0)
    REC_KEEP_DAYS: int = _get_int("REC_KEEP_DAYS", 21)

    # --- ATR: Wilder по 1-минутным свечам Binance ---
    ATR_PERIOD: int = _get_int("ATR_PERIOD", 7)
    ATR_REFRESH_SEC: float = _get_float("ATR_REFRESH_SEC", 10.0)
    BINANCE_BASE_URL: str = os.getenv("BINANCE_BASE_URL", "https://api.binance.com")
    BINANCE_FUTURES_URL: str = os.getenv("BINANCE_FUTURES_URL", "https://fapi.binance.com")

    # --- Цена Chainlink (по ней Polymarket решает исход 5m) ---
    CHAINLINK_MAX_AGE_SEC: float = _get_float("CHAINLINK_MAX_AGE_SEC", 5.0)
    # v3.3.13: 21.12.2026 в 16:58:50 UTC Polymarket выключил старую открытую ленту цен (RTDS); в новой (PolyBolt) цена
    # Chainlink — только с личным ключом Chainlink. Нет ключа — цену дают биржи (Binance + Coinbase) в масштабе Chainlink
    # со сверкой по официальному страйку каждого окна (src/exch_feed.py).
    # PRICE_SOURCE: auto — Chainlink, если есть ключ и поток жив, иначе биржи; chainlink / exch — только этот источник.
    PRICE_SOURCE: str = os.getenv("PRICE_SOURCE", "auto")
    CHAINLINK_API_KEY: str = os.getenv("CHAINLINK_API_KEY", "")            # поле «Username» ключа Chainlink Data Streams
    EXCH_DELAY_SEC: float = _get_float("EXCH_DELAY_SEC", 1.6)             # цену бирж показываем с такой же задержкой, с
    # какой приходил Chainlink (правила подбирались на ней)
    CHAINLINK_USE_POLYBOLT: bool = _get_bool("CHAINLINK_USE_POLYBOLT", True)
    CHAINLINK_POLYBOLT_URL: str = os.getenv("CHAINLINK_POLYBOLT_URL", "wss://ws-live-v2.polymarket.com/ws")
    CHAINLINK_USE_RTDS: bool = _get_bool("CHAINLINK_USE_RTDS", False)     # лента отключена Polymarket — не ходим
    CHAINLINK_RTDS_URL: str = os.getenv("CHAINLINK_RTDS_URL", "wss://ws-live-data.polymarket.com")
    POLY_API_KEY: str = os.getenv("POLY_API_KEY", "")
    POLY_API_SECRET: str = os.getenv("POLY_API_SECRET", "")
    POLY_API_PASSPHRASE: str = os.getenv("POLY_API_PASSPHRASE", "")

    # --- Polymarket / CLOB ---
    POLY_HOST: str = os.getenv("POLY_HOST", "https://clob.polymarket.com")
    GAMMA_HOST: str = os.getenv("GAMMA_HOST", "https://gamma-api.polymarket.com")
    POLY_CHAIN_ID: int = _get_int("POLY_CHAIN_ID", 137)
    POLY_PRIVATE_KEY: str = os.getenv("POLY_PRIVATE_KEY", "")
    POLY_FUNDER_ADDRESS: str = os.getenv("POLY_FUNDER_ADDRESS", "")
    USE_LIVE_BOOK_STREAM: bool = _get_bool("USE_LIVE_BOOK_STREAM", True)
    # v3.3.10 — лента биржи. Разбор 18.12: с 14.12 стакан и сделки приходят к боту с опозданием (медиана 0.8 с, четверть
    # времени >4.7 с, до 20 с; 13.12 — 25 мс). Пока лента опаздывает, бот видит стакан, которого уже нет: реальные FAK
    # не исполняются, тест покупает по старым ценам (⚡ и 🏃 с 14.12 на архиве — +40% на ставку против +12–19% до 13.12).
    # Рынки 5m этих монет — каждый своим сокетом (остальное — общим): «монета:рынок» через запятую, пусто — один сокет.
    BOOK_WS_LANES: str = os.getenv("BOOK_WS_LANES", "btc:5m,eth:5m")
    # Не входить (ни тест, ни реал) ⚡ 🎯 🏃 🔒 🛡, если стакан отстаёт от биржи больше чем на столько мс (0 — не проверять)
    BOOK_MAX_LAG_MS: int = _get_int("BOOK_MAX_LAG_MS", 1000)
    # Лента сокета опаздывает больше BOOK_LAG_RECONNECT_MS дольше BOOK_LAG_RECONNECT_SEC — переподключиться (очередь у
    # биржи сбрасывается; без этого опоздание копилось до ~20 с). 0 — не переподключать.
    BOOK_LAG_RECONNECT_MS: int = _get_int("BOOK_LAG_RECONNECT_MS", 3000)
    BOOK_LAG_RECONNECT_SEC: float = _get_float("BOOK_LAG_RECONNECT_SEC", 3.0)
    # v3.3.12 — стакан «битый» (разбор 20.12: 19.12 01:18 ask UP 0.33 при bid 0.75 — 🏃/🏃-2 «купили» в тесте, реал 10 раз
    # не исполнился при цене биржи 0.82–0.95). Порядок ленты — по номерам epoch/seq (NEX, с 14.12) всегда; дальше:
    # после каждого сообщения сверять лучшие цены с best_bid/best_ask биржи, разошлись — пересобрать стакан токена
    BOOK_BEST_CHECK: bool = _get_bool("BOOK_BEST_CHECK", True)
    # не входить ⚡ 🎯 🏃 🔒 🛡, если у стороны ask ниже bid или ask UP + ask DOWN < 0.99 (и пересобрать стакан)
    BOOK_PAIR_CHECK: bool = _get_bool("BOOK_PAIR_CHECK", True)
    # Комиссия тейкера на акцию: rate × p × (1 − p); BTC 5m/15m — своя ставка
    FEE_BTC_5M: float = _get_float("FEE_BTC_5M", 0.05)
    FEE_OTHER: float = _get_float("FEE_OTHER", 0.01)

    # --- Telegram ---
    TELEGRAM_BOT_TOKEN: str = os.getenv("TELEGRAM_BOT_TOKEN", "")
    TELEGRAM_CHAT_ID: str = os.getenv("TELEGRAM_CHAT_ID", "")

    # --- База и отчёты ---
    DB_PATH: str = os.getenv("DB_PATH", "data/bot.db")
    REPORTS_DIR: str = os.getenv("REPORTS_DIR", "data/reports")
    REPORT_HOUR_UTC: int = _get_int("REPORT_HOUR_UTC", 6)      # итог за сутки — раз в день в этот час


settings = Settings()
