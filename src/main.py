"""
Точка входа бота стратегий.

Фоновые задачи:
  - book_stream    — живой стакан Polymarket (WebSocket);
  - chainlink_feed — цена Chainlink (страйк, текущая цена, исход окна);
  - atr_feed       — ATR по 1-минутным свечам Binance;
  - strategies     — окна 5m BTC и ETH (рынки, путь, исходы) и стратегии 🛡 Сейф, ⚡ Импульс (быстрый цикл: на участке
                     входа — по каждому изменению стакана), ⛓ След-блокчейн (src/chain_follow.py — WebSocket к узлу
                     Polygon, события сделок кошелька) и ⛓ Разгон (src/roll.py), 🏃 Погоня, 🏃-2, 🏃-3; по запасу —
                     🏃 Погоня-4, 🧮 Запас, 🧮 Запас-2, 🪂 Просадка (src/zapas.py, волатильность — src/volfeed.py);
                     у реальных 🛡 и ⛓ — 🛡 Переворот (src/flip_guard.py);
  - gh_hunt        — по кнопке «🔎 Боты на GitHub»: поиск чужих ботов Up/Down по коду, итог — zip в Telegram;
  - reporting      — итог за сутки;
  - Telegram       — меню и уведомления.
"""
from __future__ import annotations
import asyncio
import logging

from config import VERSION, settings
from src import atr_feed, book_stream, chainlink_feed, reporting, runtime_state, storage, strategies, telegram_ui

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
for _name in ("httpx", "httpcore"):                 # их INFO — строка на каждый запрос, а в адресе Telegram — токен бота
    logging.getLogger(_name).setLevel(logging.WARNING)
log = logging.getLogger("polymarket-strategies-bot")


async def main():
    storage.init_db()
    runtime_state.init_from_db()
    try:
        storage.clean_retired()                     # v3.3.16, один раз: стереть записи убранных частей
    except Exception as exc:  # noqa: BLE001 — база занята: не страшно, повторим при следующем запуске
        log.warning("Старые записи не стёрты: %s", exc)
    forced_dry = False
    if not runtime_state.get("dry_run") and not settings.POLY_PRIVATE_KEY:
        runtime_state.set("dry_run", True)          # защита от «тихого» LIVE без ключа
        forced_dry = True

    app = telegram_ui.build_app()
    async with app:
        await app.start()
        await app.updater.start_polling()
        try:
            text = telegram_ui.startup_text(forced_dry)
        except Exception as exc:  # noqa: BLE001 — меню не собралось: всё равно сообщаем, что запустились и почему сбой
            log.warning("Стартовое сообщение не собралось: %s", exc)
            text = f"🤖 Бот стратегий v{VERSION} запущен, но стартовое сообщение не собралось: {exc}"
        try:
            await telegram_ui.notify(text)
        except Exception as exc:  # noqa: BLE001
            log.warning("Стартовое сообщение не ушло: %s", exc)
        from src import health
        jobs = [chainlink_feed.run_forever(), atr_feed.run_forever(), strategies.run_forever(), reporting.daily_loop(),
                health.run_forever()]                     # v3.3.10: лента биржи, CPU, цикл — раз в минуту в health
        if settings.USE_LIVE_BOOK_STREAM:
            jobs.append(book_stream.run_forever())
        tasks = [asyncio.create_task(j) for j in jobs]
        try:
            await asyncio.gather(*tasks)
        finally:
            for t in tasks:
                t.cancel()
            await app.updater.stop()
            await app.stop()


if __name__ == "__main__":
    asyncio.run(main())
