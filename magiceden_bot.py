from __future__ import annotations

"""
Stable v2: предиктивная анти-FloodWait защита для aiogram v3.

Ключевые идеи:
- Жёсткие пред-квоты ДО вызова API (без ожидания 429):
  SAFE_GLOBAL_TPS, SAFE_PM_INTERVAL, SAFE_GROUP_INTERVAL.
- Три «класса методов»: send / edit / delete с разными приоритетами и допуском.
- Delete имеет отдельные мягкие лимиты и при перегрузе может тихо пропускаться.
- Глобальный токен-бакет работает на SAFE_GLOBAL_TPS; никаких «часовых» кулдаунов.
- Пер-чатовый интервал фиксированный и безопасный (с джиттером), без больших эмбарго.
- Коалесер обновлений сохранён; рассылка равномерно размазывается.
- Обработка 429 остаётся как ultra-fallback (короткий sleep ≤ MAX_RETRY_AFTER),
  но без записи долгих блокировок — бот не «залипает».

Рассчитано на 20–30 активных пользователей с приоритетом стабильности и
минимальной задержки доставки.

Запуск:
  export TELEGRAM_BOT_TOKEN=xxxx
  python bot.py
"""

import asyncio
import json
import os
import re
import time
import html as html_lib
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Sequence, Set, Callable
from contextlib import suppress
import random
import logging
from threading import Lock  # для sync прокси-пула

try:
    # aiogram v3
    from aiogram.exceptions import TelegramRetryAfter, TelegramBadRequest, TelegramForbiddenError
except Exception:  # на случай другой сборки
    TelegramRetryAfter = type("TelegramRetryAfter", (), {})
    TelegramBadRequest = type("TelegramBadRequest", (), {})
    TelegramForbiddenError = type("TelegramForbiddenError", (), {})

import aiosql  # SQL из строк
import aiosqlite  # Асинхронный SQLite
from aiogram import Bot, Dispatcher, Router, types
from aiogram.enums import ParseMode
from aiogram.filters import Command
from aiogram.client.default import DefaultBotProperties
from aiogram.types import LinkPreviewOptions

# ваш парсер (оставлен как есть)
from parser import run_snapshot

# =============================================================================
# КОНФИГУРАЦИЯ (безопасные лимиты и прочее)
# =============================================================================

# === Безопасные (предиктивные) лимиты ===
SAFE_GLOBAL_TPS = float(os.getenv("SAFE_GLOBAL_TPS", "20.0"))   # глобально безопасно ~20 msg/s
SAFE_PM_INTERVAL = float(os.getenv("SAFE_PM_INTERVAL", "1.40"))  # лички: ≥1.3–1.5 s
SAFE_GROUP_INTERVAL = float(os.getenv("SAFE_GROUP_INTERVAL", "4.00"))  # группы: ≥3.5–4 s

# Токен-бакет (для глобального TPS)
GLOBAL_BUCKET_CAPACITY = float(os.getenv("TG_GLOBAL_BUCKET", "50"))  # короткие бурсты

# Мягкие лимиты для delete (низкий приоритет)
DELETE_MIN_GAP_PER_CHAT = float(os.getenv("DELETE_MIN_GAP_PER_CHAT", "5.0"))   # ≥5 s между delete в одном чате
DELETE_MAX_WAIT = float(os.getenv("DELETE_MAX_WAIT", "1.5"))                   # если оценка ожидания > 1.5 s — пропускаем delete

# Fallback-кап для короткого сна при редком 429
MAX_RETRY_AFTER = int(os.getenv("TG_MAX_RETRY_AFTER", "60"))  # максимум 60 s ожидания при 429

# Прочее
DB_FILE = os.getenv("BOT_DB_FILE", "bot_data.db")
BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
# if not BOT_TOKEN:
#     raise RuntimeError("Set TELEGRAM_BOT_TOKEN env var.")
# BOT_TOKEN="8453070934:AAFyz40_HPoKSbO2_xVtaBNaKEQ73gPD7nQ"

ADMIN_IDS: List[int] = [2086060667, 212031298, 6800063907, 414589178]

MAX_PAGES_CODE: int = 3
MAX_PRICE_USD: float = 10_000_000.0
MIN_DIFF_PCT: float = -100.0
MAX_DIFF_PCT: float = 100.0

ADMIN_DIFF_MIN_DEFAULT = -2.0
ADMIN_DIFF_MAX_DEFAULT = 6.0

EPHEMERAL_TTL = 5.0
PM = ParseMode.HTML

# Прокси-пул (можно отключить через env)
PROXY_FILE = os.getenv("PROXY_FILE", "proxies.txt")
PROXY_ROTATE_ONCE = False
PROXY_BLOCKING_ENABLED = os.getenv("PROXY_BLOCKING_ENABLED", "1").lower() not in {"0", "false", "no", "off"}

logging.basicConfig(level=logging.DEBUG, format="%(asctime)s [%(levelname)s] %(message)s")

# =============================================================================
# Прокси-пул (синхронный — совместим с Вашим парсером)
# =============================================================================

def _load_proxies(path: str) -> List[str]:
    try:
        with open(path, "r", encoding="utf-8") as f:
            return [line.strip() for line in f if line.strip()]
    except FileNotFoundError:
        return []

class OneShotProxyPool:
    def __init__(self, proxies: List[str], rotate_once: bool = True, cooldown_seconds: int = 120*60):
        self._items = [p.strip() for p in proxies if p.strip()]
        self._i = 0
        self._once = rotate_once
        self._cooldown = cooldown_seconds
        self._banned: Dict[str, float] = {}
        self._lock = Lock()  # sync

    @staticmethod
    def _normalize(p: str) -> str:
        p = p.strip()
        if not p.startswith(("http://", "https://")):
            p = "http://" + p
        return p

    def _is_banned_unlocked(self, norm: str) -> bool:
        now = time.monotonic()
        until = self._banned.get(norm)
        if until is None:
            return False
        if now >= until:
            self._banned.pop(norm, None)
            return False
        return True

    def ban(self, proxy: Optional[str], reason: str = "") -> None:
        if not proxy:
            return
        norm = self._normalize(proxy)
        with self._lock:
            self._banned[norm] = time.monotonic() + self._cooldown
            logging.warning(f"ProxyPool: BAN {norm} на {self._cooldown}s. Причина: {reason}")

    def next(self) -> Optional[str]:
        with self._lock:
            if not self._items:
                return None
            n = len(self._items)
            if n == 1:
                norm = self._normalize(self._items[0])
                return None if self._is_banned_unlocked(norm) else norm
            if self._once:
                while self._i < n:
                    raw = self._items[self._i]; self._i += 1
                    norm = self._normalize(raw)
                    if self._is_banned_unlocked(norm):
                        continue
                    return norm
                return None
            # round-robin
            tried = 0
            while tried < n:
                raw = self._items[self._i]; self._i = (self._i + 1) % n; tried += 1
                norm = self._normalize(raw)
                if self._is_banned_unlocked(norm):
                    continue
                return norm
            return None

_PROXIES = _load_proxies(PROXY_FILE)
_proxy_pool = OneShotProxyPool(_PROXIES, rotate_once=PROXY_ROTATE_ONCE)

def get_proxy() -> Optional[str]:
    p = _proxy_pool.next()
    if not p:
        return None
    return p if p.startswith(("http://", "https://")) else "http://" + p

def ban_proxy(proxy: Optional[str], reason: str = "") -> None:
    if not proxy:
        return
    if not PROXY_BLOCKING_ENABLED:
        return
    _proxy_pool.ban(proxy, reason)

# =============================================================================
# SQL (aiosql)
# =============================================================================

QUERIES_SQL = r"""
-- name: create_users!
CREATE TABLE IF NOT EXISTS users(
  id INTEGER PRIMARY KEY,
  username TEXT,
  name TEXT
);

-- name: create_user_settings!
CREATE TABLE IF NOT EXISTS user_settings(
  user_id INTEGER PRIMARY KEY,
  pages INTEGER,
  price_min REAL,
  price_max REAL,
  diff_min REAL,
  diff_max REAL,
  excluded TEXT,
  monitoring INTEGER
);

-- name: create_admin_settings!
CREATE TABLE IF NOT EXISTS admin_settings(
  key TEXT PRIMARY KEY,
  value TEXT
);

-- name: select_users^
SELECT id FROM users;

-- name: insert_user!
INSERT OR IGNORE INTO users(id) VALUES (:uid);

-- name: delete_user!
DELETE FROM users WHERE id=:uid;

-- name: upsert_user_settings!
INSERT OR REPLACE INTO user_settings(
  user_id, pages, price_min, price_max, diff_min, diff_max, excluded, monitoring
) VALUES (
  :user_id, :pages, :price_min, :price_max, :diff_min, :diff_max, :excluded, :monitoring
);

-- name: select_user_settings_by_user^
SELECT * FROM user_settings WHERE user_id=:user_id;

-- name: select_all_user_settings^
SELECT * FROM user_settings;

-- name: upsert_admin_setting!
INSERT OR REPLACE INTO admin_settings(key, value) VALUES (:key, :value);

-- name: select_admin_setting^
SELECT value FROM admin_settings WHERE key=:key;

-- name: select_all_admin_settings^
SELECT key, value FROM admin_settings;

-- name: upsert_user_name!
UPDATE users SET
  username = COALESCE(:username, username),
  name = COALESCE(:name, name)
WHERE id = :uid;

-- name: select_users_labeled^
SELECT id,
       CASE
         WHEN username IS NOT NULL AND username <> '' THEN '@' || username
         WHEN name IS NOT NULL AND name <> '' THEN name
         ELSE ''
       END AS label
FROM users
ORDER BY id;
"""

# =============================================================================
# Модели данных
# =============================================================================

@dataclass
class UserConfig:
    pages: int = 1
    price_min: float = 0.0
    price_max: float = float("inf")
    diff_min: float = 0.0
    diff_max: float = 2.0
    excluded: Set[str] = field(default_factory=set)
    monitoring: bool = False

@dataclass
class AdminConfig:
    max_pages: int = MAX_PAGES_CODE
    diff_min: float = ADMIN_DIFF_MIN_DEFAULT
    diff_max: float = ADMIN_DIFF_MAX_DEFAULT

# =============================================================================
# Глобальное состояние
# =============================================================================

router = Router()
_db: Optional[aiosqlite.Connection] = None
try:
    queries = aiosql.from_str(QUERIES_SQL, "aiosqlite")
except TypeError:
    queries = aiosql.from_str(QUERIES_SQL, driver_adapter="aiosqlite")

allowed_users: Set[int] = set(ADMIN_IDS)
user_cfg: Dict[int, UserConfig] = {}
admin_cfg = AdminConfig()

exchange_messages: Dict[int, Set[int]] = {}
exchange_persistent: Dict[int, int] = {}
bot_messages: Dict[int, Set[int]] = {}
user_messages: Dict[int, Set[int]] = {}

bot_instance: Optional[Bot] = None

# === Предиктивные лимитеры ===
_per_chat_locks: Dict[int, asyncio.Lock] = {}
_per_chat_next_time: Dict[int, float] = {}

_global_bucket_lock = asyncio.Lock()
_global_bucket_tokens: float = 0.0
_global_bucket_updated_at: float = 0.0

# Для delete
_last_delete_at: Dict[int, float] = {}

# Коалесер «биржи»
_exchange_last_text: Dict[int, str] = {}
_exchange_pending_text: Dict[int, str] = {}
_exchange_updater_tasks: Dict[int, asyncio.Task] = {}

# =============================================================================
# Вспомогательные утилиты
# =============================================================================

def _get_chat_lock(chat_id: int) -> asyncio.Lock:
    lock = _per_chat_locks.get(chat_id)
    if lock is None:
        lock = asyncio.Lock(); _per_chat_locks[chat_id] = lock
    return lock

def _to_int(val: Any, default: int, minv: Optional[int] = None, maxv: Optional[int] = None) -> int:
    try: n = int(val)
    except Exception: n = default
    if minv is not None: n = max(minv, n)
    if maxv is not None: n = min(maxv, n)
    return n

def _to_float(val: Any, default: float, minv: Optional[float] = None, maxv: Optional[float] = None) -> float:
    try: x = float(val)
    except Exception: x = default
    if minv is not None: x = max(minv, x)
    if maxv is not None: x = min(maxv, x)
    return x

# =============================================================================
# Инициализация БД/состояния
# =============================================================================

async def db() -> aiosqlite.Connection:
    global _db
    if _db is None:
        _db = await aiosqlite.connect(DB_FILE)
        _db.row_factory = aiosqlite.Row
        await queries.create_users(_db)
        await queries.create_user_settings(_db)
        await queries.create_admin_settings(_db)
        await _db.commit()
        await _ensure_admin_defaults(_db)
        await _sanitize_admin_settings(_db)
        await _load_state(_db)
    return _db

async def _ensure_admin_defaults(conn: aiosqlite.Connection) -> None:
    rec = await queries.select_admin_setting(conn, key="max_pages")
    if not rec:
        await queries.upsert_admin_setting(conn, key="max_pages", value=str(MAX_PAGES_CODE))
    rec = await queries.select_admin_setting(conn, key="global_diff_min")
    if not rec:
        await queries.upsert_admin_setting(conn, key="global_diff_min", value=str(ADMIN_DIFF_MIN_DEFAULT))
    rec = await queries.select_admin_setting(conn, key="global_diff_max")
    if not rec:
        await queries.upsert_admin_setting(conn, key="global_diff_max", value=str(ADMIN_DIFF_MAX_DEFAULT))
    await conn.commit()

async def _sanitize_admin_settings(conn: aiosqlite.Connection) -> None:
    rec = await queries.select_admin_setting(conn, key="max_pages"); cur = rec[0][0] if rec else None
    try: v = int(cur)
    except Exception: v = MAX_PAGES_CODE
    v = max(1, min(v, MAX_PAGES_CODE))
    if str(v) != str(cur):
        await queries.upsert_admin_setting(conn, key="max_pages", value=str(v))

    rec = await queries.select_admin_setting(conn, key="global_diff_min"); cur = rec[0][0] if rec else None
    try: gmin = float(cur)
    except Exception: gmin = ADMIN_DIFF_MIN_DEFAULT
    gmin = max(MIN_DIFF_PCT, min(MAX_DIFF_PCT, gmin))
    if str(gmin) != str(cur):
        await queries.upsert_admin_setting(conn, key="global_diff_min", value=str(gmin))

    rec = await queries.select_admin_setting(conn, key="global_diff_max"); cur = rec[0][0] if rec else None
    try: gmax = float(cur)
    except Exception: gmax = ADMIN_DIFF_MAX_DEFAULT
    gmax = max(MIN_DIFF_PCT, min(MAX_DIFF_PCT, gmax))
    if str(gmax) != str(cur):
        await queries.upsert_admin_setting(conn, key="global_diff_max", value=str(gmax))
    await conn.commit()

async def _load_state(conn: aiosqlite.Connection) -> None:
    global allowed_users, user_cfg, admin_cfg
    async with conn.execute("SELECT id FROM users") as cur:
        async for row in cur:
            uid = int(row[0])
            if uid not in ADMIN_IDS:
                allowed_users.add(uid)
    async with conn.execute("SELECT * FROM user_settings") as cur:
        async for row in cur:
            excluded = set(json.loads(row[6])) if row[6] else set()
            cfg = UserConfig(
                pages=int(row[1] or 1),
                price_min=float(row[2] or 0.0),
                price_max=float(row[3]) if row[3] not in (None, 0) else float("inf"),
                diff_min=float(row[4] or 0.0),
                diff_max=float(row[5] or 2.0),
                excluded=excluded,
                monitoring=bool(row[7] or 0),
            )
            user_cfg[int(row[0])] = cfg
    rec = await queries.select_admin_setting(conn, key="max_pages")
    if rec and rec[0][0] is not None:
        admin_cfg.max_pages = _to_int(rec[0][0], MAX_PAGES_CODE, 1, MAX_PAGES_CODE)
    rec = await queries.select_admin_setting(conn, key="global_diff_min")
    if rec and rec[0][0] is not None:
        admin_cfg.diff_min = _to_float(rec[0][0], ADMIN_DIFF_MIN_DEFAULT, MIN_DIFF_PCT, MAX_DIFF_PCT)
    rec = await queries.select_admin_setting(conn, key="global_diff_max")
    if rec and rec[0][0] is not None:
        admin_cfg.diff_max = _to_float(rec[0][0], ADMIN_DIFF_MAX_DEFAULT, MIN_DIFF_PCT, MAX_DIFF_PCT)

async def _persist_user(uid: int) -> None:
    conn = await db(); await queries.insert_user(conn, uid=uid); await conn.commit()

async def _persist_user_settings(uid: int) -> None:
    cfg = user_cfg[uid]
    conn = await db()
    await queries.upsert_user_settings(
        conn,
        user_id=uid,
        pages=cfg.pages,
        price_min=cfg.price_min,
        price_max=(0 if cfg.price_max == float("inf") else cfg.price_max),
        diff_min=cfg.diff_min,
        diff_max=cfg.diff_max,
        excluded=json.dumps(sorted(list(cfg.excluded))),
        monitoring=int(cfg.monitoring),
    )
    await conn.commit()

async def _persist_admin_settings() -> None:
    conn = await db()
    await queries.upsert_admin_setting(conn, key="max_pages", value=str(admin_cfg.max_pages))
    await queries.upsert_admin_setting(conn, key="global_diff_min", value=str(admin_cfg.diff_min))
    await queries.upsert_admin_setting(conn, key="global_diff_max", value=str(admin_cfg.diff_max))
    await conn.commit()

# =============================================================================
# Пред-квоты: допуск ДО вызова API
# =============================================================================

METHOD_COST = {"send": 1.0, "edit": 1.0, "delete": 0.3}

def _is_group_like(chat_id: int) -> bool:
    return chat_id < 0

async def _init_rate_limits() -> None:
    global _global_bucket_tokens, _global_bucket_updated_at
    _global_bucket_tokens = 0.0  # стартуем пустыми токенами, чтобы не было бурста
    _global_bucket_updated_at = time.monotonic()

async def _wait_per_chat_slot(chat_id: int, *, kind: str = "send") -> None:
    now = time.monotonic()
    base = SAFE_GROUP_INTERVAL if _is_group_like(chat_id) else SAFE_PM_INTERVAL
    # delete дополнительно замедлим в одном чате
    if kind == "delete":
        last = _last_delete_at.get(chat_id, 0.0)
        if now - last < DELETE_MIN_GAP_PER_CHAT:
            await asyncio.sleep(DELETE_MIN_GAP_PER_CHAT - (now - last))
    unlock_at = _per_chat_next_time.get(chat_id, 0.0)
    if now < unlock_at:
        await asyncio.sleep(unlock_at - now)
    _per_chat_next_time[chat_id] = time.monotonic() + base + random.uniform(0.01, 0.08)
    if kind == "delete":
        _last_delete_at[chat_id] = time.monotonic()

async def _estimate_global_wait(cost: float = 1.0) -> float:
    async with _global_bucket_lock:
        now = time.monotonic()
        elapsed = now - _global_bucket_updated_at
        tokens = min(GLOBAL_BUCKET_CAPACITY, _global_bucket_tokens + max(0.0, elapsed) * SAFE_GLOBAL_TPS)
        if tokens >= cost:
            return 0.0
        need = (cost - tokens) / max(SAFE_GLOBAL_TPS, 0.001)
        return max(0.0, need)

async def _wait_global_slot(cost: float = 1.0) -> None:
    global _global_bucket_tokens, _global_bucket_updated_at
    while True:
        async with _global_bucket_lock:
            now = time.monotonic()
            elapsed = now - _global_bucket_updated_at
            if elapsed > 0:
                _global_bucket_tokens = min(GLOBAL_BUCKET_CAPACITY,
                                            _global_bucket_tokens + elapsed * SAFE_GLOBAL_TPS)
                _global_bucket_updated_at = now
            if _global_bucket_tokens >= cost:
                _global_bucket_tokens -= cost
                return
            need = (cost - _global_bucket_tokens) / max(SAFE_GLOBAL_TPS, 0.001)
        await asyncio.sleep(need + random.uniform(0.005, 0.02))

# =============================================================================
# Универсальная обёртка вызовов Telegram (без «часовых» кулдаунов)
# =============================================================================

FALLBACK_MAX_ATTEMPTS = 4

def _extract_retry_after(e: Exception) -> Optional[int]:
    # aiogram v3
    if isinstance(e, TelegramRetryAfter):
        ra = getattr(e, "retry_after", None)
        if isinstance(ra, (int, float)):
            return max(1, int(ra if float(ra).is_integer() else int(ra) + 1))
    s = str(e) or ""
    sl = s.lower()
    m = re.search(r"retry\s*after\s*([\d\.]+)", sl)
    if m:
        try:
            v = float(m.group(1)); return max(1, int(v if v.is_integer() else int(v) + 1))
        except Exception:
            pass
    m = re.search(r"retry\s*(?:in|after)\s*([\d\.]+)\s*sec", sl)
    if m:
        try:
            v = float(m.group(1)); return max(1, int(v if v.is_integer() else int(v) + 1))
        except Exception:
            pass
    return None

async def _tg_call_with_retry(
    chat_id: int,
    call_coro_factory: Callable[[], "asyncio.Future"],
    *,
    what: str,
    kind: str = "send",  # send | edit | delete
    max_attempts: int = FALLBACK_MAX_ATTEMPTS,
) -> Any:
    """Предиктивный допуск + мягкий fallback на случай редкого 429/сетевых ошибок.
    Без записи долгих кулдаунов — стабильность выше, чат не залипает.
    """
    lock = _get_chat_lock(chat_id)
    attempt = 0
    async with lock:
        while True:
            attempt += 1
            # Пред-квоты ДО запроса
            await _wait_global_slot(cost=METHOD_COST.get(kind, 1.0))
            await _wait_per_chat_slot(chat_id, kind=kind)
            try:
                return await call_coro_factory()
            except Exception as e:
                el = (str(e) or "").lower()
                # Не-ретраебл
                if isinstance(e, TelegramForbiddenError) or any(k in el for k in [
                    "chat not found","bot was blocked","user is deactivated","forbidden",
                    "have no rights","not enough rights","peer_id_invalid"
                ]):
                    logging.warning(f"{what}: forbidden/peer issue chat={chat_id}: {e}")
                    raise
                status = getattr(e, "status", None) or getattr(getattr(e, "response", None), "status", None)
                # FloodWait / Too Many Requests — редкий fallback
                if status == 429 or "too many requests" in el or "flood" in el:
                    best_ra = _extract_retry_after(e) or 1
                    sleep_s = max(1, min(best_ra, MAX_RETRY_AFTER)) + random.uniform(0.02, 0.15)
                    logging.warning(f"{what}: fallback 429 {best_ra}s -> sleep {sleep_s:.1f}s (attempt {attempt}/{max_attempts})")
                    if attempt < max_attempts:
                        await asyncio.sleep(sleep_s)
                        continue
                    raise
                if any(k in el for k in ["timeout","timed out","try again later","bad gateway",
                                          "service unavailable","gateway","internal server error",
                                          "network is unreachable","connection aborted","temporary failure"]):
                    backoff = min(2 ** attempt * 0.25, 5.0)
                    sleep_s = backoff + random.uniform(0.02, 0.20)
                    logging.warning(f"{what}: transient -> retry in {sleep_s:.2f}s (attempt {attempt}/{max_attempts}) — {e}")
                    if attempt < max_attempts:
                        await asyncio.sleep(sleep_s)
                        continue
                    raise
                if isinstance(e, TelegramBadRequest) or "bad request" in el:
                    logging.warning(f"{what}: bad request (non-retryable), chat={chat_id}: {e}")
                    raise
                logging.exception(f"{what}: unexpected (attempt {attempt}/{max_attempts}): {e}")
                if attempt < max_attempts:
                    await asyncio.sleep(min(0.5 + 0.5 * attempt, 3.0) + random.uniform(0.02, 0.15))
                    continue
                raise

# =============================================================================
# Биржевой коалесер и форматтер
# =============================================================================

def _fits_admin_global_diff(deal: Dict[str, Any]) -> bool:
    diff = deal.get("difference_percent")
    if diff is None:
        return False
    return admin_cfg.diff_min <= float(diff) <= admin_cfg.diff_max

def _fits_user_filters(deal: Dict[str, Any], cfg: UserConfig) -> bool:
    slug = (deal.get("slug") or "").lower()
    link = (deal.get("link") or "").lower()
    if slug in cfg.excluded:
        return False
    for ex in cfg.excluded:
        if ex in link:
            return False
    price = deal.get("price"); diff = deal.get("difference_percent")
    if price is None or diff is None:
        return False
    p = float(price); d = float(diff)
    if p < cfg.price_min or p > cfg.price_max:
        return False
    if d < cfg.diff_min or d > cfg.diff_max:
        return False
    return True

def _format_deals_summary(deals: Sequence[Dict[str, Any]], limit: int = 30) -> str:
    if not deals:
        return "📭 Сейчас подходящих сделок нет."
    out: List[str] = []
    for i, d in enumerate(deals[:limit], 1):
        name = d.get("collection", "Unknown")
        price = d.get("price"); floor = d.get("list"); offer = d.get("offer"); diff = d.get("difference_percent")
        link = d.get("link")
        sym = d.get("symbol", "ETH")

        roy = d.get("royalty_percent")
        roy_str = f"{roy:.2f}" if isinstance(roy, (int, float)) else None

        price_str = f"{price:.2f}" if isinstance(price, (int, float)) else "?"
        floor_str = f"{floor:.4f}" if isinstance(floor, (int, float)) else "?"
        offer_str = f"{offer:.4f}" if isinstance(offer, (int, float)) else "?"
        diff_str = f"{diff:.2f}" if isinstance(diff, (int, float)) else "?"
        safe_name = html_lib.escape(str(name), quote=False)
        safe_link = html_lib.escape(str(link), quote=True)
        title = f"<a href=\"{safe_link}\">{safe_name}</a>" if link else safe_name

        out.append(
            f"{i}. {title}\n"
            f"   💵 ${price_str}\n"
            f"   🧾 Floor: {floor_str} {sym}\n"
            f"   🤝 Offer: {offer_str} {sym}\n"
            f"   👑 Роялти: {roy_str}%\n"
            f"   📉 Разрыв: {diff_str}%\n"
        )
    return "\n".join(out)

async def set_exchange_text(bot: Bot, uid: int, text: str) -> None:
    if _exchange_last_text.get(uid) == text and _exchange_pending_text.get(uid) == text:
        return
    _exchange_pending_text[uid] = text
    task = _exchange_updater_tasks.get(uid)
    if task is None or task.done():
        _exchange_updater_tasks[uid] = asyncio.create_task(_run_exchange_updater(bot, uid))

async def _run_exchange_updater(bot: Bot, uid: int) -> None:
    current_task = asyncio.current_task()
    try:
        while True:
            cfg = user_cfg.get(uid)
            if not (cfg and cfg.monitoring):
                _exchange_pending_text.pop(uid, None)
                return
            pending = _exchange_pending_text.get(uid)
            if pending is None:
                return
            if _exchange_last_text.get(uid) == pending:
                _exchange_pending_text.pop(uid, None)
                return
            msg_id = exchange_persistent.get(uid)
            # EDIT
            if msg_id:
                try:
                    async def _do_edit():
                        return await bot.edit_message_text(
                            text=pending, chat_id=uid, message_id=msg_id,
                            link_preview_options=LinkPreviewOptions(is_disabled=True),
                        )
                    await _tg_call_with_retry(uid, _do_edit, what="exchange_updater:edit", kind="edit")
                    _exchange_last_text[uid] = pending
                    if _exchange_pending_text.get(uid) == pending:
                        _exchange_pending_text.pop(uid, None)
                        return
                    continue
                except Exception as e:
                    s = (str(e) or "").lower()
                    edit_not_found = ("message to edit not found" in s) or ("message identifier is not specified" in s)
                    cant_be_edited = ("message can't be edited" in s) or ("message is too old" in s)
                    if isinstance(e, TelegramForbiddenError) or any(k in s for k in [
                        "chat not found","bot was blocked","user is deactivated","forbidden",
                        "have no rights","not enough rights","peer_id_invalid"
                    ]):
                        logging.warning(f"exchange_updater:edit: peer issue chat={uid}: {e}")
                        try: await stop_monitoring(uid)
                        except Exception: pass
                        return
                    if not (edit_not_found or cant_be_edited):
                        await asyncio.sleep(0.3)
                        continue
            # SEND
            try:
                async def _do_send():
                    return await bot.send_message(uid, pending, link_preview_options=LinkPreviewOptions(is_disabled=True))
                sent = await _tg_call_with_retry(uid, _do_send, what="exchange_updater:send", kind="send")
                if sent:
                    old = exchange_persistent.get(uid)
                    exchange_persistent[uid] = sent.message_id
                    bot_messages.setdefault(uid, set()).add(sent.message_id)
                    _exchange_last_text[uid] = pending
                    if old:
                        with suppress(Exception):
                            async def _do_del():
                                return await bot.delete_message(uid, old)
                            # Перед удалением проверим оценку ожидания
                            est_wait = max(await _estimate_global_wait(METHOD_COST["delete"]),
                                           max(0.0, _per_chat_next_time.get(uid, 0.0) - time.monotonic()))
                            if est_wait <= DELETE_MAX_WAIT:
                                await _tg_call_with_retry(uid, _do_del, what="exchange_updater:cleanup_old", kind="delete")
                                bot_messages.get(uid, set()).discard(old)
                                exchange_messages.get(uid, set()).discard(old)
                if _exchange_pending_text.get(uid) == pending:
                    _exchange_pending_text.pop(uid, None)
                    return
            except Exception as e:
                if isinstance(e, TelegramForbiddenError) or any(k in (str(e).lower()) for k in [
                    "chat not found","bot was blocked","user is deactivated","forbidden",
                    "have no rights","not enough rights","peer_id_invalid"
                ]):
                    logging.warning(f"exchange_updater:send: peer issue chat={uid}: {e}")
                    try: await stop_monitoring(uid)
                    except Exception: pass
                    return
                await asyncio.sleep(0.3)
                continue
    finally:
        if _exchange_updater_tasks.get(uid) is current_task:
            _exchange_updater_tasks.pop(uid, None)

# =============================================================================
# Мониторинг: равномерная рассылка, когорты
# =============================================================================

async def _active_users() -> List[int]:
    return [uid for uid, cfg in user_cfg.items() if cfg.monitoring and uid in allowed_users]

async def _process_user_tick(bot: Bot, uid: int, raw_deals: List[Dict[str, Any]]) -> None:
    cfg = user_cfg.get(uid)
    if not cfg or not cfg.monitoring:
        return
    deals = [d for d in raw_deals if _fits_user_filters(d, cfg)]
    deals.sort(key=lambda x: float(x.get("difference_percent", 9e9)))
    await set_exchange_text(bot, uid, _format_deals_summary(deals))

async def global_monitor_loop(bot: Bot) -> None:
    logging.info("monitor_loop: START")
    try:
        while True:
            uids = await _active_users()
            if not uids:
                break
            # лёгкая рандомизация порядка, чтобы не бить в один момент
            random.shuffle(uids)

            max_pages = max(user_cfg[uid].pages for uid in uids)
            max_pages = max(1, min(max_pages, admin_cfg.max_pages))

            try:
                raw = await asyncio.wait_for(
                    run_snapshot(max_pages, 300, get_proxy=get_proxy, on_bad_proxy=ban_proxy),
                    timeout=55,
                )
            except asyncio.TimeoutError:
                logging.warning("Parser timeout — пропускаю итерацию")
                raw = []
            except asyncio.CancelledError:
                logging.info("monitor_loop: CANCEL requested"); raise
            except Exception:
                logging.exception("Parser error"); raw = []

            raw = [d for d in raw if _fits_admin_global_diff(d)]

            # Разбиваем на небольшие когортные пачки, чтобы гарантированно не выйти за SAFE_GLOBAL_TPS
            batch_size = max(1, int(SAFE_GLOBAL_TPS // 2))  # напр. 10 при 20 tps
            for i in range(0, len(uids), batch_size):
                batch = uids[i:i+batch_size]
                tasks = [asyncio.create_task(_process_user_tick(bot, uid, raw)) for uid in batch]
                if tasks:
                    await asyncio.gather(*tasks, return_exceptions=True)
                # короткий интервал между когортами
                await asyncio.sleep(1.0 + random.uniform(0.0, 0.3))

            # небольшой тик между циклами
            await asyncio.sleep(2.0 + random.uniform(0.0, 0.6))
    except asyncio.CancelledError:
        logging.info("monitor_loop: CANCELLED"); raise
    except Exception:
        logging.exception("monitor_loop: UNHANDLED exception")
    finally:
        logging.info("monitor_loop: STOP")
        await _cleanup_all_exchange(bot)

async def _cleanup_all_exchange(bot: Bot) -> None:
    for uid, mids in list(exchange_messages.items()):
        for mid in list(mids):
            try:
                # Проверим оценку ожидания, чтобы не тратить квоту на чистку
                est_wait = max(await _estimate_global_wait(METHOD_COST["delete"]),
                               max(0.0, _per_chat_next_time.get(uid, 0.0) - time.monotonic()))
                if est_wait > DELETE_MAX_WAIT:
                    continue
                async def _do():
                    return await bot.delete_message(uid, mid)
                await _tg_call_with_retry(uid, _do, what="_cleanup_all_exchange:delete", kind="delete")
            except Exception:
                pass
            finally:
                mids.discard(mid)
        exchange_messages.pop(uid, None)

# =============================================================================
# Отправка/удаление (с пред-допуском)
# =============================================================================

async def send_persistent_message(bot: Bot, chat_id: int, text: str) -> Optional[types.Message]:
    what = "send_persistent"
    try:
        async def _do():
            return await bot.send_message(chat_id, text, link_preview_options=LinkPreviewOptions(is_disabled=True))
        sent = await _tg_call_with_retry(chat_id, _do, what=what, kind="send")
        if sent:
            bot_messages.setdefault(chat_id, set()).add(sent.message_id)
        return sent
    except Exception as e:
        logging.warning(f"{what}: failed chat={chat_id}: {e}")
        return None

async def send_ephemeral(bot: Bot, chat_id: int, text: str, *, ttl: Optional[float] = None) -> None:
    what = "send_ephemeral"
    try:
        async def _do():
            return await bot.send_message(chat_id, text, link_preview_options=LinkPreviewOptions(is_disabled=True))
        sent = await _tg_call_with_retry(chat_id, _do, what=what, kind="send")
        if sent is None:
            return
        bot_messages.setdefault(chat_id, set()).add(sent.message_id)
        exchange_messages.setdefault(chat_id, set()).add(sent.message_id)
        if ttl is not None:
            jitter = random.uniform(0.0, 2.5)
            asyncio.create_task(_delete_after(chat_id, sent.message_id, ttl + jitter))
    except Exception as e:
        logging.warning(f"{what}: failed chat={chat_id}: {e}")

async def _delete_after(chat_id: int, message_id: int, delay: float) -> None:
    await asyncio.sleep(delay)
    if bot_instance is None:
        return
    # Оценим ожидание заранее: если дорого — пропускаем удаление
    est_wait = max(await _estimate_global_wait(METHOD_COST["delete"]),
                   max(0.0, _per_chat_next_time.get(chat_id, 0.0) - time.monotonic()))
    if est_wait > DELETE_MAX_WAIT:
        bot_messages.get(chat_id, set()).discard(message_id)
        user_messages.get(chat_id, set()).discard(message_id)
        exchange_messages.get(chat_id, set()).discard(message_id)
        return
    what = "_delete_after"
    try:
        async def _do():
            return await bot_instance.delete_message(chat_id, message_id)
        await _tg_call_with_retry(chat_id, _do, what=what, kind="delete")
    except Exception as e:
        if "message to delete not found" in str(e).lower():
            pass
        else:
            logging.debug(f"{what}: delete failed chat={chat_id} msg={message_id}: {e}")
    finally:
        bot_messages.get(chat_id, set()).discard(message_id)
        user_messages.get(chat_id, set()).discard(message_id)
        exchange_messages.get(chat_id, set()).discard(message_id)

# =============================================================================
# Команды/обработчики (сохранено из Вашего кода)
# =============================================================================

def _norm_slug_or_url(s: str) -> str:
    s = s.strip()
    m = re.search(r"opensea\.io/collection/([\w\-]+)", s)
    if m:
        return m.group(1).lower()
    return s.lower()

@router.message(Command("start"))
async def cmd_start(message: types.Message) -> None:
    uid = message.from_user.id
    await db()
    if uid in ADMIN_IDS:
        allowed_users.add(uid)
    if uid not in allowed_users:
        await _ephemeral_reply(message, "🚫 У Вас нет доступа. Попросите администратора добавить Вас.")
        return
    await _persist_user(uid)
    user_cfg.setdefault(uid, UserConfig())
    conn = await db()
    u = message.from_user
    username = (u.username or None)
    fullname = " ".join([x for x in [u.first_name, u.last_name] if x]) or None
    try:
        await queries.upsert_user_name(conn, uid=uid, username=username, name=fullname)
        await conn.commit()
    except Exception as e:
        logging.debug(f"upsert_user_name failed: {e}")
    await _ephemeral_reply(
        message,
        (
            "Привет! Команды:\n"
            "/pages [N] — число страниц.\n"
            "/price [min] [max] — диапазон $.\n"
            "/diff [max] или /diffrange [min] [max] — разрыв %.\n"
            "/exclude add [slug|url] | clear | list — исключения.\n"
            "/settings — текущие настройки.\n"
            "/monitor start|stop — мониторинг."
        ),
    )

async def _ephemeral_reply(message: types.Message, text: str) -> None:
    if not (message and message.chat and bot_instance):
        return
    # /monitor start|stop — оставляем постоянным
    if re.match(r"^/monitor(?:@\w+)?\s+(start|stop)\b", (message.text or "").strip(), re.IGNORECASE):
        await send_persistent_message(bot_instance, message.chat.id, text)
        return
    uid = message.from_user.id
    cfg = user_cfg.get(uid)
    ttl = 10.0 if (cfg and cfg.monitoring) else None
    if cfg and cfg.monitoring:
        user_messages.setdefault(message.chat.id, set()).add(message.message_id)
        jitter = random.uniform(0.0, 2.5)
        asyncio.create_task(_delete_after(message.chat.id, message.message_id, 10.0 + jitter))
    await send_ephemeral(bot_instance, message.chat.id, text, ttl=ttl)

@router.message(Command("settings"))
async def cmd_settings(message: types.Message) -> None:
    uid = message.from_user.id
    await db()
    if uid not in allowed_users:
        await _ephemeral_reply(message, "🚫 Нет доступа")
        return
    cfg = user_cfg.setdefault(uid, UserConfig())
    max_price_display = "∞" if cfg.price_max == float("inf") else f"{cfg.price_max:.0f}"
    monitoring = "включён" if cfg.monitoring else "выключен"
    txt = (
        "<b>Настройки</b>:\n"
        f"• Страницы: <b>{cfg.pages}</b> из <b>{admin_cfg.max_pages}</b>\n"
        f"• Диапазон цен: <b>{cfg.price_min:.0f}-{max_price_display}$</b>\n"
        f"• Разрыв (личный): <b>{cfg.diff_min:.2f}% … {cfg.diff_max:.2f}%</b>\n"
        f"• Разрыв (глобальный): <b>{admin_cfg.diff_min:.2f}% … {admin_cfg.diff_max:.2f}%</b>\n"
        f"• Исключений: <b>{len(cfg.excluded)}</b>\n"
        f"• Мониторинг: <b>{monitoring}</b>"
    )
    await _ephemeral_reply(message, txt)

@router.message(Command("pages"))
async def cmd_pages(message: types.Message) -> None:
    uid = message.from_user.id
    await db()
    if uid not in allowed_users:
        await _ephemeral_reply(message, "🚫 Нет доступа"); return
    parts = (message.text or "").split(maxsplit=1)
    if len(parts) < 2:
        current = user_cfg.setdefault(uid, UserConfig()).pages
        await _ephemeral_reply(message, f"Текущие страницы: {current}. Введите /pages [N], 1…{admin_cfg.max_pages}.")
        return
    try:
        n = int(parts[1].strip())
    except Exception:
        await _ephemeral_reply(message, "Неверный формат. Укажите число."); return
    n = max(1, min(n, admin_cfg.max_pages))
    user_cfg.setdefault(uid, UserConfig()).pages = n
    await _persist_user_settings(uid)
    await _ephemeral_reply(message, f"Количество страниц установлено: {n}.")

@router.message(Command("price"))
async def cmd_price(message: types.Message) -> None:
    uid = message.from_user.id
    await db()
    if uid not in allowed_users:
        await _ephemeral_reply(message, "🚫 Нет доступа"); return
    args = (message.text or "")[6:].replace(",", ".").split()
    if len(args) < 2:
        await _ephemeral_reply(message, "Использование: /price [мин] [макс]. Макс=0 ➜ без лимита."); return
    try:
        min_v = float(args[0]); max_v = float(args[1])
    except Exception:
        await _ephemeral_reply(message, "Неверный формат. Укажите два числа."); return
    min_v = max(0.0, min(min_v, MAX_PRICE_USD))
    if max_v <= 0:
        max_v = float("inf")
    else:
        max_v = max(0.0, min(max_v, MAX_PRICE_USD))
    if min_v > (max_v if max_v != float("inf") else min_v):
        await _ephemeral_reply(message, "Мин цена не может быть больше макс."); return
    cfg = user_cfg.setdefault(uid, UserConfig())
    cfg.price_min, cfg.price_max = min_v, max_v
    await _persist_user_settings(uid)
    await _ephemeral_reply(message, "Диапазон цен обновлён.")

@router.message(Command("diff"))
async def cmd_diff(message: types.Message) -> None:
    uid = message.from_user.id
    await db()
    if uid not in allowed_users:
        await _ephemeral_reply(message, "🚫 Нет доступа"); return
    args = (message.text or "")[5:].replace(",", ".").split()
    if not args:
        await _ephemeral_reply(message, "Использование: /diff [процент]. Для диапазона: /diffrange [мин] [макс]."); return
    try: mx = float(args[0])
    except Exception:
        await _ephemeral_reply(message, "Неверный формат. Укажите число."); return
    mx = max(MIN_DIFF_PCT, min(MAX_DIFF_PCT, mx))
    cfg = user_cfg.setdefault(uid, UserConfig())
    if mx < cfg.diff_min: cfg.diff_min = mx
    cfg.diff_max = mx
    await _persist_user_settings(uid)
    await _ephemeral_reply(message, f"Максимальный разрыв установлен: {cfg.diff_max:.2f}%.")

@router.message(Command("diffrange"))
async def cmd_diffrange(message: types.Message) -> None:
    uid = message.from_user.id
    await db()
    if uid not in allowed_users:
        await _ephemeral_reply(message, "🚫 Нет доступа"); return
    args = (message.text or "")[10:].replace(",", ".").split()
    if len(args) < 2:
        await _ephemeral_reply(message, "Использование: /diffrange [мин] [макс] (в %).\n"); return
    try:
        mn = max(MIN_DIFF_PCT, min(MAX_DIFF_PCT, float(args[0])))
        mx = max(MIN_DIFF_PCT, min(MAX_DIFF_PCT, float(args[1])))
    except Exception:
        await _ephemeral_reply(message, "Неверный формат. Укажите два числа."); return
    if mn > mx:
        await _ephemeral_reply(message, "Мин разрыв не может быть больше макс."); return
    cfg = user_cfg.setdefault(uid, UserConfig())
    cfg.diff_min, cfg.diff_max = mn, mx
    await _persist_user_settings(uid)
    await _ephemeral_reply(message, f"Диапазон разницы установлен: {mn:.2f}% … {mx:.2f}%.")

@router.message(Command("exclude"))
async def cmd_exclude(message: types.Message) -> None:
    uid = message.from_user.id
    await db()
    if uid not in allowed_users:
        await _ephemeral_reply(message, "🚫 Нет доступа"); return
    args = (message.text or "").split()
    if len(args) < 2:
        await _ephemeral_reply(message, "Использование: /exclude add [slug|url] | clear | list"); return
    sub = args[1].lower(); cfg = user_cfg.setdefault(uid, UserConfig())
    if sub == "add" and len(args) >= 3:
        slug = _norm_slug_or_url(args[2])
        if len(cfg.excluded) >= 2000:
            await _ephemeral_reply(message, "Достигнут лимит исключений (2000). Удалите лишнее."); return
        cfg.excluded.add(slug); await _persist_user_settings(uid)
        await _ephemeral_reply(message, f"Коллекция/ссылка '{slug}' исключена."); return
    if sub == "clear":
        cfg.excluded.clear(); await _persist_user_settings(uid)
        await _ephemeral_reply(message, "Список исключений очищен."); return
    if sub == "list":
        if cfg.excluded:
            preview = ", ".join(list(sorted(cfg.excluded))[:50]); more = "…" if len(cfg.excluded) > 50 else ""
            await _ephemeral_reply(message, f"Исключены ({len(cfg.excluded)}): {preview}{more}")
        else:
            await _ephemeral_reply(message, "Список исключений пуст.")
        return
    await _ephemeral_reply(message, "Неверная команда исключения. Используйте add/clear/list.")

@router.message(Command("monitor"))
async def cmd_monitor(message: types.Message) -> None:
    uid = message.from_user.id
    await db()
    if uid not in allowed_users:
        await _ephemeral_reply(message, "🚫 Нет доступа"); return
    parts = (message.text or "").split()
    cfg = user_cfg.setdefault(uid, UserConfig())
    if len(parts) < 2:
        status = "включён" if cfg.monitoring else "выключен"
        await _ephemeral_reply(message, f"Мониторинг сейчас {status}. Используйте /monitor start или /monitor stop.")
        return
    sub = parts[1].lower()
    if sub == "start":
        cfg.monitoring = True; await _persist_user_settings(uid)
        # сброс коалесера
        _exchange_pending_text.pop(uid, None)
        t = _exchange_updater_tasks.pop(uid, None)
        if t and not t.done():
            t.cancel()
            with suppress(Exception):
                await t
        _exchange_last_text.pop(uid, None)
        old = exchange_persistent.pop(uid, None)
        if old and bot_instance:
            with suppress(Exception):
                async def _do_del():
                    return await bot_instance.delete_message(uid, old)
                est_wait = max(await _estimate_global_wait(METHOD_COST["delete"]),
                               max(0.0, _per_chat_next_time.get(uid, 0.0) - time.monotonic()))
                if est_wait <= DELETE_MAX_WAIT:
                    await _tg_call_with_retry(uid, _do_del, what="cmd_monitor:start:delete_main", kind="delete")
        if bot_instance:
            await send_persistent_message(bot_instance, uid, "✅ Мониторинг запущен. Обновляю биржу…")
            await set_exchange_text(bot_instance, uid, "📈 Биржа запускается...")
        # Запуск глобальной петли, если нужно
        if hasattr(cmd_monitor, "_monitor_task") and cmd_monitor._monitor_task and not cmd_monitor._monitor_task.done():
            pass
        else:
            cmd_monitor._monitor_task = asyncio.create_task(global_monitor_loop(bot_instance))
        return
    if sub == "stop":
        await stop_monitoring(uid)
        if bot_instance:
            await send_persistent_message(bot_instance, uid, "⏹ Мониторинг остановлен. Биржа очищена.")
        return
    await _ephemeral_reply(message, "Неверная команда. Используйте start или stop.")

async def stop_monitoring(uid: int) -> None:
    await db()
    cfg = user_cfg.get(uid)
    if cfg:
        cfg.monitoring = False; await _persist_user_settings(uid)
    _exchange_pending_text.pop(uid, None)
    task = _exchange_updater_tasks.pop(uid, None)
    if task and not task.done():
        task.cancel()
        with suppress(Exception):
            await task
    _exchange_last_text.pop(uid, None)
    if bot_instance:
        main_msg_id = exchange_persistent.pop(uid, None)
        if main_msg_id:
            with suppress(Exception):
                async def _do_del_main():
                    return await bot_instance.delete_message(uid, main_msg_id)
                est_wait = max(await _estimate_global_wait(METHOD_COST["delete"]),
                               max(0.0, _per_chat_next_time.get(uid, 0.0) - time.monotonic()))
                if est_wait <= DELETE_MAX_WAIT:
                    await _tg_call_with_retry(uid, _do_del_main, what="stop_monitoring:delete_main", kind="delete")
        mids = exchange_messages.get(uid, set())
        for mid in list(mids):
            with suppress(Exception):
                async def _do_del_tmp():
                    return await bot_instance.delete_message(uid, mid)
                est_wait = max(await _estimate_global_wait(METHOD_COST["delete"]),
                               max(0.0, _per_chat_next_time.get(uid, 0.0) - time.monotonic()))
                if est_wait <= DELETE_MAX_WAIT:
                    await _tg_call_with_retry(uid, _do_del_tmp, what="stop_monitoring:delete_tmp", kind="delete")
            mids.discard(mid)
        exchange_messages.pop(uid, None)

@router.message(Command("help"))
async def cmd_help(message: types.Message) -> None:
    uid = message.from_user.id
    await db()
    if uid in ADMIN_IDS:
        text = (
            "Команды пользователя:\n"
            "/pages [N] — число страниц.\n"
            "/price [мин] [макс] — диапазон $.\n"
            "/diff [макс] или /diffrange [мин] [макс] — разрыв %.\n"
            "/exclude add|clear|list — исключения.\n"
            "/settings — показать настройки.\n"
            "/monitor start|stop — мониторинг.\n\n"
            "Команды администратора:\n"
            "/adduser [id], /removeuser [id], /listusers\n"
            "/setmaxpages [N] — глобальный лимит страниц.\n"
            "/setglobaldiff [мин] [макс] — глобальная фильтрация разницы.\n"
        )
    elif uid in allowed_users:
        text = (
            "Команды пользователя:\n"
            "/pages [N] — число страниц.\n"
            "/price [мин] [макс] — диапазон $.\n"
            "/diff [макс] или /diffrange [мин] [макс] — разрыв %.\n"
            "/exclude add|clear|list — исключения.\n"
            "/settings — показать настройки.\n"
            "/monitor start/stop — мониторинг.\n"
        )
    else:
        await _ephemeral_reply(message, "🚫 У Вас нет доступа."); return
    await _ephemeral_reply(message, text)

@router.message(Command("adduser"))
async def cmd_adduser(message: types.Message) -> None:
    uid = message.from_user.id
    await db()
    if uid not in ADMIN_IDS:
        await _ephemeral_reply(message, "🚫 Нет прав администратора"); return
    parts = (message.text or "").split(maxsplit=1)
    if len(parts) < 2:
        await _ephemeral_reply(message, "Использование: /adduser [id]."); return
    try: new_id = int(parts[1].strip())
    except Exception:
        await _ephemeral_reply(message, "ID должен быть числом."); return
    await _persist_user(new_id)
    allowed_users.add(new_id)
    user_cfg.setdefault(new_id, UserConfig())
    await _persist_user_settings(new_id)
    await _ephemeral_reply(message, f"Пользователь {new_id} добавлен.")

@router.message(Command("removeuser"))
async def cmd_removeuser(message: types.Message) -> None:
    uid = message.from_user.id
    conn = await db()
    if uid not in ADMIN_IDS:
        await _ephemeral_reply(message, "🚫 Нет прав администратора"); return
    parts = (message.text or "").split(maxsplit=1)
    if len(parts) < 2:
        await _ephemeral_reply(message, "Использование: /removeuser [id]."); return
    try: rem_id = int(parts[1].strip())
    except Exception:
        await _ephemeral_reply(message, "ID должен быть числом."); return
    if rem_id in ADMIN_IDS:
        await _ephemeral_reply(message, "Нельзя удалить администратора."); return
    await queries.delete_user(conn, uid=rem_id)
    await queries.delete_user_settings(conn, user_id=rem_id)
    await conn.commit()
    allowed_users.discard(rem_id)
    user_cfg.pop(rem_id, None)
    await stop_monitoring(rem_id)
    await _ephemeral_reply(message, f"Пользователь {rem_id} удалён.")

@router.message(Command("listusers"))
async def cmd_listusers(message: types.Message) -> None:
    uid = message.from_user.id
    conn = await db()
    if uid not in ADMIN_IDS:
        await _ephemeral_reply(message, "🚫 Нет прав администратора"); return
    rows = await queries.select_users_labeled(conn)
    users = []
    for r in rows:
        if isinstance(r, (tuple, list)):
            rid = r[0]; label = r[1] if len(r) > 1 else ""
        elif hasattr(r, "keys"):
            rid = r["id"]; label = r["label"]
        else:
            rid = r; label = ""
        users.append(f"{rid} — {label}" if label else f"{rid}")
    text = "Нет зарегистрированных пользователей." if not users else "Разрешённые пользователи:\n" + "\n".join(users)
    await _ephemeral_reply(message, text)

@router.message(Command("setmaxpages"))
async def cmd_setmaxpages(message: types.Message) -> None:
    uid = message.from_user.id
    await db()
    if uid not in ADMIN_IDS:
        await _ephemeral_reply(message, "🚫 Нет прав администратора"); return
    parts = (message.text or "").split(maxsplit=1)
    if len(parts) < 2:
        current = admin_cfg.max_pages
        await _ephemeral_reply(message, f"Текущий лимит страниц: {current}. Использование: /setmaxpages [N], где N ≤ {MAX_PAGES_CODE}.")
        return
    try: val = int(parts[1].strip())
    except Exception:
        await _ephemeral_reply(message, "Введите число."); return
    val = max(1, min(val, MAX_PAGES_CODE))
    admin_cfg.max_pages = val
    await _persist_admin_settings()
    for u, cfg in user_cfg.items():
        if cfg.pages > val:
            cfg.pages = val
            await _persist_user_settings(u)
    await _ephemeral_reply(message, f"Новый лимит страниц: {val}.")

@router.message(Command("setglobaldiff"))
async def cmd_setglobaldiff(message: types.Message) -> None:
    uid = message.from_user.id
    await db()
    if uid not in ADMIN_IDS:
        await _ephemeral_reply(message, "🚫 Нет прав администратора"); return
    args = (message.text or "")[13:].replace(",", ".").split()
    if len(args) < 2:
        await _ephemeral_reply(message, f"Сейчас глобально: {admin_cfg.diff_min:.2f}% … {admin_cfg.diff_max:.2f}%. Использование: /setglobaldiff [мин] [макс].")
        return
    try:
        mn = max(MIN_DIFF_PCT, min(MAX_DIFF_PCT, float(args[0])))
        mx = max(MIN_DIFF_PCT, min(MAX_DIFF_PCT, float(args[1])))
    except Exception:
        await _ephemeral_reply(message, "Неверный формат. Укажите два числа."); return
    if mn > mx:
        await _ephemeral_reply(message, "Мин не может быть больше макс."); return
    admin_cfg.diff_min, admin_cfg.diff_max = mn, mx
    await _persist_admin_settings()
    await _ephemeral_reply(message, f"Глобальная фильтрация разницы установлена: {mn:.2f}% … {mx:.2f}%.")

@router.message(Command("selftest"))
async def cmd_selftest(message: types.Message) -> None:
    uid = message.from_user.id
    await db()
    if uid not in ADMIN_IDS:
        await _ephemeral_reply(message, "🚫 Нет прав администратора"); return
    try:
        tmp_uid = 999000001
        await _persist_user(tmp_uid)
        user_cfg[tmp_uid] = UserConfig(pages=1, price_min=10, price_max=100, diff_min=-5, diff_max=5, excluded={"bored-ape"})
        await _persist_user_settings(tmp_uid)
        sample = [
            {"slug": "bored-ape", "price": 50, "difference_percent": 1.0, "collection": "BAYC", "list": 1.0, "offer": 1.0, "link": "https://opensea.io/collection/bored-ape"},
            {"slug": "okay-bears", "price": 5, "difference_percent": 1.0, "collection": "OKB", "list": 1.0, "offer": 1.0, "link": "https://opensea.io/collection/okay-bears"},
            {"slug": "doodles", "price": 50, "difference_percent": 10.0, "collection": "Doodles", "list": 1.0, "offer": 1.0, "link": "https://opensea.io/collection/doodles"},
            {"slug": "cool-cats", "price": 50, "difference_percent": 2.0, "collection": "Cool Cats", "list": 1.0, "offer": 1.0, "link": "https://opensea.io/collection/cool-cats"},
        ]
        raw = [d for d in sample if _fits_admin_global_diff(d)]
        out = [d for d in raw if _fits_user_filters(d, user_cfg[tmp_uid])]
        assert len(out) == 1 and out[0]["slug"] == "cool-cats", f"Unexpected filter result: {out}"
        await queries.delete_user_settings(await db(), user_id=tmp_uid)
        await queries.delete_user(await db(), uid=tmp_uid)
        await (await db()).commit()
        user_cfg.pop(tmp_uid, None)
        await _ephemeral_reply(message, "✅ SELFTEST OK: exclude/filters/admin prefilter работают.")
    except AssertionError as ae:
        await _ephemeral_reply(message, f"❌ SELFTEST FAIL: {ae}")
    except Exception as e:
        await _ephemeral_reply(message, f"❌ SELFTEST EXC: {e}")

@router.message()
async def _track_incoming(message: types.Message) -> None:
    text = (message.text or "").strip()
    if not re.match(r"^/monitor(?:@\w+)?\s+(start|stop)\b", text, re.IGNORECASE):
        user_messages.setdefault(message.chat.id, set()).add(message.message_id)
        uid = message.from_user.id
        cfg = user_cfg.get(uid)
        if cfg and cfg.monitoring:
            asyncio.create_task(_delete_after(message.chat.id, message.message_id, 10.0))

# =============================================================================
# Старт
# =============================================================================

async def on_startup() -> None:
    await db()
    await _init_rate_limits()
    logging.info("Bot started and DB initialized (safe anti-FloodWait v2)")

def main() -> None:
    global bot_instance
    bot_instance = Bot(BOT_TOKEN, default=DefaultBotProperties(parse_mode=PM))
    dp = Dispatcher()
    dp.include_router(router)
    dp.startup.register(on_startup)
    asyncio.run(dp.start_polling(bot_instance))

if __name__ == "__main__":
    main()
