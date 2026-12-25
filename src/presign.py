"""
Пул предподписанных ордеров 🛡 Сейфа, ⚡ Импульса, 🏃 Погони, ⛓ Следа и Разгона, 🧮 Запаса и 🪂 Просадки. Ордер подписываем
на подходе к участку входа, в момент сигнала он только отправляется — без подписи и без запросов метаданных рынка.
Неиспользованные после окна просто выбрасываются: они нигде не размещены и ничего не стоят.

🛡: за SAFE_PRESIGN_LEAD_SEC до участка входа (у BTC — с 62 с до конца, у остальных — с 15 с) — по каждому токену окна
столько ордеров, сколько ордеров за окно (safe_tries): FAK BUY на сумму ставки с потолком safe_pmax.

⚡ (v3.3.6, при 🏃 Догоне): за IMP_PRESIGN_LEAD_SEC до участка входа — по каждому токену окна IMP_PRESIGN_N ордеров FAK
BUY на сумму ставки с потолком «💰 Реал до» (imp_live_pmax). 🏃 Погоня ETH (v3.3.7) — так же, ETHC_PRESIGN_*, потолок
«💲 Цена до» (ethc_pmax).

⛓ и ⛓ Разгон (v3.3.16, chain_follow.prepare): за 10 с до участка — по 2 ордера на каждый токен окна на сумму ставки (потолок
followc_pmax и roll_pmax).

🧮 Запас, 🪂 Просадка и 🏃 Погоня-4 (v3.3.15, src/zapas.py): вход — как у 🏃 (потолок «💲 Цена»); после реальной покупки сразу
подписываются ➕ докупка (тот же токен) и лесенка ордеров 🛑 стопа на другую сторону (STOP_CAPS).

Если SDK не умеет подписать или отправить готовый ордер (PresignUnsupported) или отправка готового ордера падает с
непонятной ошибкой — предподпись выключается до рестарта, ордера идут обычной отправкой (подпись + отправка в момент
сигнала), а причина видна на экране стратегии. Пауза самой биржи («trading is disabled», перезапуск движка, post-only) —
не причина (v3.3.4): реальные ордера просто не шлются 30 с, предподпись остаётся.
"""
from __future__ import annotations
import asyncio
import logging
import time
from dataclasses import dataclass

log = logging.getLogger("presign")

SIGN_MS_KEEP = 50
WAIT_SEC = 10.0             # дольше очереди на подпись по одному токену не ждём


@dataclass
class Signed:
    order: object
    token: str
    cap: float
    want: float         # сумма, на которую просили подписать
    usdc: float         # сумма в ордере (подрезана под точность биржи)
    end_ts: int
    created: float


_pool: dict[str, list[Signed]] = {}
_busy: set = set()
status: dict = {"enabled": True, "ok": None, "error": "", "signed": 0, "used": 0, "sign_ms": [], "disabled_at": 0.0,
                 "told": False}


def reset() -> None:
    _pool.clear()
    _busy.clear()
    status.update(enabled=True, ok=None, error="", signed=0, used=0, sign_ms=[], disabled_at=0.0, told=False)


def _match(s: Signed, cap: float, want: float) -> bool:
    return abs(s.cap - cap) < 1e-9 and abs(s.want - want) < 0.005


def available(token: str, cap: float, want: float) -> int:
    return sum(1 for s in _pool.get(token, []) if _match(s, cap, want))


def disable(reason: str) -> None:
    if status["enabled"]:
        log.warning("Предподпись выключена: %s", reason)
    status.update(enabled=False, ok=False, error=str(reason)[:200], disabled_at=time.time())


async def prepare(tokens: list[str], cap: float, want: float, n: int, end_ts: int) -> int:
    """Дописать пул до n ордеров на каждый токен (тот же потолок и сумма). Ордера на другие суммы/потолки по тому же
    токену остаются (⛓, 🛡 и 🧮 торгуют одними токенами BTC 5m на разные суммы). Токен как раз
    подписывают для другой стратегии — ждём очереди (v3.3.15; раньше пропускали, и второй стратегии готовых не
    доставалось). Возвращает, сколько подписали сейчас."""
    from src import polymarket_client
    made = 0
    for token in tokens:
        t_wait = time.monotonic()
        while token in _busy and time.monotonic() - t_wait < WAIT_SEC:
            await asyncio.sleep(0.02)
        if not status["enabled"] or not token or token in _busy:
            continue
        _busy.add(token)
        try:
            have = sum(1 for s in _pool.get(token, []) if _match(s, cap, want))
            while have < n:
                t0 = time.perf_counter()
                order, amount = await polymarket_client.presign_buy(token, cap, want)
                status["sign_ms"] = (status["sign_ms"] + [(time.perf_counter() - t0) * 1000])[-SIGN_MS_KEEP:]
                _pool.setdefault(token, []).append(Signed(order, token, cap, want, amount, int(end_ts), time.time()))
                have += 1
                made += 1
                status["signed"] += 1
                await asyncio.sleep(0)                    # подпись считает процессор — между ордерами пускаем остальных
            status.update(ok=True, error="")
        except polymarket_client.PresignUnsupported as exc:
            disable(str(exc))
        except Exception as exc:  # noqa: BLE001 — сеть/SDK: попробуем в следующем окне
            status["error"] = f"{exc}"[:200]
            log.warning("Предподпись %s: %s", token, exc)
        finally:
            _busy.discard(token)
    return made


def take(token: str, cap: float, want: float) -> Signed | None:
    """Готовый ордер для токена (потолок и сумма — как просили) или None."""
    lst = _pool.get(token) or []
    for i, s in enumerate(lst):
        if _match(s, cap, want):
            status["used"] += 1
            return lst.pop(i)
    return None


def trim(now: float) -> int:
    """Выбросить ордера закончившихся окон."""
    n = 0
    for token in list(_pool):
        keep = [s for s in _pool[token] if s.end_ts > now]
        n += len(_pool[token]) - len(keep)
        if keep:
            _pool[token] = keep
        else:
            _pool.pop(token, None)
    return n


def sign_ms() -> float | None:
    xs = sorted(status["sign_ms"])
    return xs[len(xs) // 2] if xs else None


def status_text(enabled_by_config: bool) -> str:
    if not enabled_by_config:
        return ("⏸ выключена в настройках (LOCK_PRESIGN / FOLLOW_PRESIGN / SAFE_PRESIGN / IMP_PRESIGN / ETHC_PRESIGN=false) — ордер "
                "подписывается в момент сигнала")
    if not status["enabled"]:
        return f"❌ не работает: {status['error'] or 'ошибка SDK'} — ордера идут обычной отправкой"
    if status["ok"] is None:
        return "ещё не было (подписывает, когда 🛡, ⚡, 🏃, ⛓, 🧮 или 🪂 в 🔴 реально и бот в LIVE)"
    ms = sign_ms()
    from src import polymarket_client
    meth = polymarket_client.post_method()
    return (f"✅ работает: подписано {status['signed']}, отправлено {status['used']}"
            + (f", подпись ~{ms:.0f} мс" if ms is not None else "") + (f", отправка через {meth}" if meth else "")
            + (f" (последняя ошибка: {status['error']})" if status["error"] else ""))
