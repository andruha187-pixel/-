"""
🔎 Поиск чужих ботов для рынков Polymarket Up/Down (5m / 15m) на GitHub — по КОДУ, а не по названию: так находятся и
«замаскированные» репозитории без README. Кнопка «🔎 Боты на GitHub» в главном меню. Итог — zip (CSV + JSON + список
репозиториев) приходит файлом в Telegram; его пересылаешь мне — я скачиваю репозитории, проверяю на подвох и прогоняю
их правила по нашим архивам.

Токен GitHub (поиск по коду без входа GitHub не даёт): classic, без галочек — права для поиска по открытому коду не
нужны. Берётся из переменной GITHUB_TOKEN (Coolify → Environment Variables) или присылается боту сообщением: такое
сообщение бот сразу удаляет из чата, токен держит только в памяти (до перезапуска), в базу и логи не пишет.

GitHub разрешает 10 поисков по коду в минуту, поэтому полный прогон — ~15–30 минут, идёт в фоне (торговлю не тормозит).
Только чтение: в чужие репозитории ничего не пишется.
"""
from __future__ import annotations

import asyncio
import csv
import datetime as dt
import io
import json
import logging
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile

from config import settings

log = logging.getLogger(__name__)

API = "https://api.github.com"
UA = "polymarket-strategies-bot/gh-hunt"
SEARCH_PAUSE = 6.5            # с между запросами поиска (лимит GitHub — 10 в минуту)
META_PAUSE = 0.3
MAX_PAGES = 10                # по 100 результатов; GitHub отдаёт не больше 1000 на запрос
TOKEN_RE = re.compile(r"\b(ghp_[A-Za-z0-9]{20,}|github_pat_[A-Za-z0-9_]{20,}|gho_[A-Za-z0-9]{20,})\b")

QUERIES = [
    '"updown-5m"',
    '"updown-5m" language:Python',
    '"updown-5m" language:TypeScript',
    '"updown-5m" language:JavaScript',
    '"updown-5m" language:Go',
    '"updown-5m" language:Rust',
    '"updown-15m"',
    '"updown-15m" language:Python',
    '"btc-updown-5m"',
    '"crypto_prices_chainlink"',
    '"ws-live-data.polymarket.com"',
    '"updown" "create_and_post_order"',
    '"updown" "py_clob_client"',
    '"updown" "clob-client"',
    '"updown" "OrderType.FAK"',
    '"updown" chainlink twap',
    '"Up or Down" polymarket 5m',
    '"Up or Down" polymarket 15m',
    'polymarket "price to beat"',
    'polymarket updown snipe',
]

_mem_token = {"value": ""}
status: dict = {"running": False, "started": 0.0, "phase": "", "q": 0, "nq": len(QUERIES), "repos": 0, "meta": 0,
                "done_ts": 0.0, "last_repos": 0, "last_no_readme": 0, "last_file": "", "error": ""}
_task: dict = {"t": None}


def find_token(text: str) -> str | None:
    m = TOKEN_RE.search(text or "")
    return m.group(1) if m else None


def set_token(tok: str) -> None:
    _mem_token["value"] = tok.strip()


def token() -> str:
    return (settings.GITHUB_TOKEN or "").strip() or _mem_token["value"]


def token_source() -> str:
    if (settings.GITHUB_TOKEN or "").strip():
        return "из переменной GITHUB_TOKEN"
    return "прислан в чат (в памяти до перезапуска)" if _mem_token["value"] else "не задан"


# ------------------------------------------------------------------ сеть ----

def _request(url: str, tok: str) -> tuple[int, dict, bytes]:
    headers = {"Accept": "application/vnd.github+json", "User-Agent": UA, "X-GitHub-Api-Version": "2022-11-28"}
    if tok:
        headers["Authorization"] = f"Bearer {tok}"
    for attempt in range(8):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=60) as resp:
                return resp.status, dict(resp.headers), resp.read()
        except urllib.error.HTTPError as e:
            body = e.read() or b""
            hdr = {k: v for k, v in (e.headers or {}).items()}
            limited = (hdr.get("Retry-After") or hdr.get("X-RateLimit-Remaining") == "0"
                       or b"rate limit" in body.lower())
            if e.code in (403, 429) and limited:
                wait = int(hdr.get("Retry-After") or 0)
                reset = hdr.get("X-RateLimit-Reset")
                if not wait and reset and str(reset).isdigit():
                    wait = int(reset) - int(time.time()) + 2
                time.sleep(min(max(wait, 15), 900))
                continue
            if e.code in (500, 502, 503, 504):
                time.sleep(5 * (attempt + 1))
                continue
            return e.code, hdr, body
        except (urllib.error.URLError, TimeoutError, ConnectionError):
            time.sleep(5 * (attempt + 1))
    return 0, {}, b""


class TokenError(Exception):
    pass


def _search(query: str, tok: str) -> list[dict]:
    out: list[dict] = []
    for page in range(1, MAX_PAGES + 1):
        url = f"{API}/search/code?" + urllib.parse.urlencode({"q": query, "per_page": 100, "page": page})
        code, _h, body = _request(url, tok)
        time.sleep(SEARCH_PAUSE)
        if code == 401:
            raise TokenError("GitHub не принял токен (401) — проверь его или сделай новый")
        if code in (404, 422):
            break
        if code != 200:
            log.warning("gh_hunt: %s → %s %s", query, code, body[:200])
            break
        data = json.loads(body)
        items = data.get("items") or []
        out.extend(items)
        total = int(data.get("total_count") or 0)
        if len(items) < 100 or page * 100 >= min(total, 1000):
            break
    return out


def _meta(full: str, tok: str) -> dict:
    code, _h, body = _request(f"{API}/repos/{full}", tok)
    time.sleep(META_PAUSE)
    if code != 200:
        return {"error": f"HTTP {code}"}
    r = json.loads(body)
    code_r, _h2, _b2 = _request(f"{API}/repos/{full}/readme", tok)
    time.sleep(META_PAUSE)
    return {
        "stars": r.get("stargazers_count", 0), "forks": r.get("forks_count", 0),
        "created": (r.get("created_at") or "")[:10], "pushed": (r.get("pushed_at") or "")[:10],
        "size_kb": r.get("size", 0), "language": r.get("language") or "", "archived": bool(r.get("archived")),
        "is_fork": bool(r.get("fork")), "description": (r.get("description") or "").replace("\n", " ")[:200],
        "has_readme": code_r == 200,
    }


def run_blocking(tok: str, out_dir: str) -> str:
    """Весь поиск (блокирующий — запускать в отдельном потоке). Возвращает путь к zip."""
    repos: dict[str, dict] = {}
    status.update(phase="поиск по коду", q=0, nq=len(QUERIES), repos=0, meta=0)
    for qi, q in enumerate(QUERIES, 1):
        status["q"] = qi
        for it in _search(q, tok):
            repo = it.get("repository") or {}
            full = repo.get("full_name")
            if not full:
                continue
            r = repos.setdefault(full, {"repo": full, "url": repo.get("html_url") or f"https://github.com/{full}",
                                        "queries": [], "files": []})
            if q not in r["queries"]:
                r["queries"].append(q)
            path = it.get("path") or ""
            if path and path not in r["files"] and len(r["files"]) < 30:
                r["files"].append(path)
        status["repos"] = len(repos)
    status["phase"] = "описания репозиториев"
    for i, (full, r) in enumerate(sorted(repos.items()), 1):
        r.update(_meta(full, tok))
        status["meta"] = i
    rows = sorted(repos.values(), key=lambda r: (len(r["queries"]), r.get("pushed") or ""), reverse=True)
    stamp = dt.datetime.now(dt.timezone.utc).strftime("%Y%m%d_%H%M")
    cols = ["repo", "url", "stars", "forks", "created", "pushed", "size_kb", "language", "has_readme", "is_fork",
            "archived", "description", "n_queries", "queries", "files"]
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(cols)
    for r in rows:
        w.writerow([r.get("repo"), r.get("url"), r.get("stars"), r.get("forks"), r.get("created"), r.get("pushed"),
                    r.get("size_kb"), r.get("language"), int(bool(r.get("has_readme"))), int(bool(r.get("is_fork"))),
                    int(bool(r.get("archived"))), r.get("description"), len(r["queries"]), " | ".join(r["queries"]),
                    " | ".join(r["files"][:10])])
    no_readme = sum(1 for r in rows if r.get("has_readme") is False)
    meta = {"made_utc": stamp, "queries": QUERIES, "repos": len(rows), "no_readme": no_readme}
    os.makedirs(out_dir, exist_ok=True)
    path = os.path.join(out_dir, f"gh_bots_{stamp}.zip")
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
        z.writestr(f"gh_bots_{stamp}.csv", "﻿" + buf.getvalue())
        z.writestr(f"gh_bots_{stamp}.json", json.dumps({"meta": meta, "repos": rows}, ensure_ascii=False, indent=1))
        z.writestr("repos.txt", "\n".join(r["repo"] for r in rows) + "\n")
    status.update(last_repos=len(rows), last_no_readme=no_readme, last_file=os.path.basename(path))
    return path


# ------------------------------------------------------------- в боте ----

def running() -> bool:
    return bool(status["running"])


def start() -> str:
    """Запустить поиск в фоне. Возвращает текст для чата."""
    if running():
        return "🔎 Поиск уже идёт."
    tok = token()
    if not tok:
        return "❌ Нет токена GitHub."
    loop = asyncio.get_running_loop()          # без цикла asyncio — RuntimeError (статус не трогаем)
    status.update(running=True, started=time.time(), error="", phase="старт", q=0, repos=0, meta=0)
    _task["t"] = loop.create_task(_job(tok))
    return ("🔎 Начал поиск ботов на GitHub — это ~15–30 минут (GitHub разрешает 10 поисков в минуту), торговлю не "
            "тормозит. Когда закончу, пришлю сюда zip со списком: его перешли Claude.")


async def _job(tok: str) -> None:
    from src import telegram_ui
    try:
        out_dir = os.path.join(settings.REPORTS_DIR, "github")
        path = await asyncio.to_thread(run_blocking, tok, out_dir)
        await telegram_ui.send_document(
            path, f"🔎 Боты Polymarket на GitHub: {status['last_repos']} репозиториев, из них без README "
                  f"{status['last_no_readme']}. Перешли этот файл Claude.")
    except TokenError as exc:
        status["error"] = str(exc)
        await telegram_ui.notify(f"❌ Поиск на GitHub: {exc}.")
    except Exception as exc:  # noqa: BLE001
        status["error"] = f"{exc}"[:200]
        log.warning("gh_hunt: %s", exc)
        await telegram_ui.notify(f"❌ Поиск на GitHub прервался: {exc}"[:400])
    finally:
        status.update(running=False, done_ts=time.time(), phase="")


def status_text() -> str:
    if running():
        mins = int((time.time() - status["started"]) // 60)
        part = (f"запрос {status['q']}/{status['nq']}" if status["phase"] == "поиск по коду"
                else f"описания {status['meta']}/{status['repos']}")
        return f"🔎 Ищу: {part}, найдено репозиториев {status['repos']}, идёт {mins} мин."
    lines = []
    if status["done_ts"]:
        when = dt.datetime.fromtimestamp(status["done_ts"]).strftime("%d.%m %H:%M")
        lines.append(f"Последний поиск: {when} — " + (f"ошибка: {status['error']}" if status["error"] else
                     f"{status['last_repos']} репозиториев, без README {status['last_no_readme']} (файл отправлен)."))
    return "\n".join(lines)
