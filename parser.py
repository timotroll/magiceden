#!/usr/bin/env python3
# -*- coding: utf-8 -*-

import asyncio
import json
import os
import random
import time
import logging
from decimal import Decimal, ROUND_HALF_UP
from typing import Optional, Dict
from urllib.parse import quote
from datetime import datetime, timezone

import httpx
from fake_useragent import UserAgent

# ===================== НАСТРОЙКИ =====================
_fee_cache_dirty = False

CONCURRENCY = 48  # конкурентность для задач, где всё ещё могут быть MMM-запросы
PARSER_TASK_TIMEOUT = float(os.getenv("PER_TASK_TIMEOUT", "60.0"))

# ==== DEBUG BULK DUMP ====
BULK_DEBUG_ENABLED = os.getenv("BULK_DEBUG_ENABLED", "1").lower() not in {"0", "false", "no", "off"}
BULK_DEBUG_DIR     = os.getenv("BULK_DEBUG_DIR", "bulk_debug")
BULK_DEBUG_KEEP    = int(os.getenv("BULK_DEBUG_KEEP", "100"))  # хранить не более N последних файлов


# Комиссии (глобальные)
DEFAULT_BUYER_FEE_PCT = Decimal("0.02")
DEFAULT_TAKER_FEE_PCT = Decimal("0.02")

# Таймауты (по умолчанию — для ESCROW)
CONNECT_TIMEOUT = 1.0
READ_TIMEOUT    = 2.5
WRITE_TIMEOUT   = 2.0
POOL_TIMEOUT    = 2.0

# Отдельный таймаут для MMM (пер-фаза httpx) + общий дедлайн
MMM_HTTPX_TIMEOUT = httpx.Timeout(connect=1.0, read=2.5, write=2.0, pool=2.0)
MMM_OVERALL_DEADLINE_SEC = 3.0

# Пулы соединений на клиента
MAX_CONNECTIONS = 15
MAX_KEEPALIVE   = 15

# Файлы
SLUGS_FILE     = "collection_slugs.txt"
OUTPUT_JSON    = "results.json"
FEE_CACHE_FILE = "fee_cache.json"  # кеш параметров fee/листинга/mmm

# ===================== КОНСТАНТЫ API =====================

ESCROW_STATS_URL_TPL = "https://api-mainnet.magiceden.io/rpc/getCollectionEscrowStats/{slug}"
# Мульти-эндпоинт для батчинга escrow:
MULTI_ESCROW_STATS_URL_TPL = "https://api-mainnet.magiceden.io/rpc/getMultiCollectionEscrowStats/{symbols}"

MMM_POOLS_URL        = "https://api-mainnet.magiceden.io/v2/mmm/pools"
CRYPTO_TICKER_URL    = "https://api-mainnet.magiceden.io/v2/cryptoTicker/price"

LAMPORTS_PER_SOL = Decimal("1000000000")

# Общие параметры для escrow
ESCROW_COMMON_PARAMS = {
    "status": "all",
    "edge_cache": "true",
    "enableFloorWithFee": "true",
}

# ===================== USER-AGENT РОТАЦИЯ =====================

_UA = UserAgent()
def random_user_agent() -> str:
    return _UA.random

# ===================== УТИЛИТЫ =====================

def _round3(x: Decimal) -> Decimal:
    return x.quantize(Decimal("0.001"), rounding=ROUND_HALF_UP)

def _to_sol_lamports(lamports) -> Decimal:
    return Decimal(str(lamports)) / LAMPORTS_PER_SOL

def _dec(v, default="0"):
    try:
        return Decimal(str(v))
    except Exception:
        return Decimal(default)

def _is_native_me(listing_type: Optional[str]) -> bool:
    lt = (listing_type or "").upper()
    return ("M2" in lt) or ("MAGIC" in lt and "EDEN" in lt)

def read_lines(path: str) -> list[str]:
    if not os.path.exists(path):
        return []
    out = []
    with open(path, "r", encoding="utf-8") as f:
        for line in f:
            s = line.strip()
            if not s or s.startswith("#"):
                continue
            out.append(s)
    return out

def decimal_to_float(x):
    if x is None:
        return None
    if isinstance(x, Decimal):
        return float(x)
    return x

def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()

def _as_int_lamports(v) -> Optional[int]:
    if v is None:
        return None
    try:
        return int(Decimal(str(v)))
    except Exception:
        return None

def _rotate_keep_most_recent(dir_path: str, keep: int) -> None:
    try:
        files = [os.path.join(dir_path, f) for f in os.listdir(dir_path) if f.endswith(".json")]
    except FileNotFoundError:
        return
    except Exception:
        return
    if len(files) <= keep:
        return
    files.sort(key=lambda p: os.path.getmtime(p))
    for p in files[:-keep]:
        try:
            os.remove(p)
        except Exception:
            pass

async def _debug_dump_bulk_payload(name: str, obj: dict) -> None:
    """Асинхронно (но с синхронной записью) сохраняет payload bulk-запроса в json."""
    if not BULK_DEBUG_ENABLED:
        return
    try:
        os.makedirs(BULK_DEBUG_DIR, exist_ok=True)
        fname = f"{int(time.time()*1000)}_{name}.json"
        path = os.path.join(BULK_DEBUG_DIR, fname)
        with open(path, "w", encoding="utf-8") as f:
            json.dump(obj, f, ensure_ascii=False, indent=2, separators=(",", ": "))
        _rotate_keep_most_recent(BULK_DEBUG_DIR, BULK_DEBUG_KEEP)
    except Exception as e:
        logging.debug("bulk debug dump failed: %s", e)

# ===================== КЕШ =====================

_fee_cache_lock = asyncio.Lock()
_fee_cache: dict[str, dict] = {}

def _load_fee_cache(path: str) -> dict:
    if not os.path.exists(path):
        return {}
    try:
        with open(path, "r", encoding="utf-8") as f:
            obj = json.load(f)
            if isinstance(obj, dict):
                return obj
    except Exception:
        pass
    return {}

async def _save_fee_cache(path: str):
    # атомарная запись с ретраями (Windows-friendly)
    data = json.dumps(_fee_cache, ensure_ascii=False, indent=2, separators=(",", ": "))
    tmp = f"{path}.tmp.{os.getpid()}.{int(time.time()*1000)}"
    for attempt in range(20):  # ~2 сек максимум
        try:
            with open(tmp, "w", encoding="utf-8") as f:
                f.write(data)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, path)
            return
        except PermissionError:
            try:
                os.remove(tmp)
            except OSError:
                pass
            await asyncio.sleep(0.1 * (attempt + 1))
    with open(path, "w", encoding="utf-8") as f:
        f.write(data)

async def flush_fee_cache():
    global _fee_cache_dirty
    if _fee_cache_dirty:
        await _save_fee_cache(FEE_CACHE_FILE)
        _fee_cache_dirty = False

def cache_has(slug: str) -> bool:
    return slug in _fee_cache

async def cache_put_if_absent(slug: str, payload: dict):
    global _fee_cache_dirty
    async with _fee_cache_lock:
        if slug not in _fee_cache:
            _fee_cache[slug] = payload
            _fee_cache_dirty = True

# ===================== МЕТРИКИ =====================

_metrics = {
    "escrow_sum": 0.0,
    "escrow_cnt": 0,
    "escrow_min": None,
    "escrow_max": None,
    "mmm_sum": 0.0,
    "mmm_cnt": 0,
    "mmm_min": None,
    "mmm_max": None,
}
_metrics_lock = asyncio.Lock()

async def record_metric(kind: str, elapsed: float):
    if kind not in ("escrow", "mmm"):
        return
    async with _metrics_lock:
        if kind == "escrow":
            _metrics["escrow_sum"] += elapsed
            _metrics["escrow_cnt"] += 1
            _metrics["escrow_min"] = elapsed if _metrics["escrow_min"] is None else min(_metrics["escrow_min"], elapsed)
            _metrics["escrow_max"] = elapsed if _metrics["escrow_max"] is None else max(_metrics["escrow_max"], elapsed)
        else:
            _metrics["mmm_sum"] += elapsed
            _metrics["mmm_cnt"] += 1
            _metrics["mmm_min"] = elapsed if _metrics["mmm_min"] is None else min(_metrics["mmm_min"], elapsed)
            _metrics["mmm_max"] = elapsed if _metrics["mmm_max"] is None else max(_metrics["mmm_max"], elapsed)

# ===================== HTTP-клиенты =====================

_clients: list[httpx.AsyncClient] = []
_clients_inited = False

def _timeout() -> httpx.Timeout:
    return httpx.Timeout(connect=CONNECT_TIMEOUT, read=READ_TIMEOUT, write=WRITE_TIMEOUT, pool=POOL_TIMEOUT)

def _limits() -> httpx.Limits:
    return httpx.Limits(max_connections=MAX_CONNECTIONS, max_keepalive_connections=MAX_KEEPALIVE, keepalive_expiry=30.0)

async def _make_client() -> httpx.AsyncClient:
    """Создаёт общий httpx.AsyncClient с аккуратными лимитами и таймаутами."""
    return httpx.AsyncClient(
        http2=False,
        timeout=_timeout(),
        limits=_limits(),
        verify=True,
    )
async def _wrap_with_timeout(slug: str, coro):
    """Запускает корутину с пер-тасковым таймаутом и безопасно перехватывает ошибки.
    Возвращает словарь в формате parser: как минимум с ключом 'collection'."""
    try:
        return await asyncio.wait_for(coro, timeout=PARSER_TASK_TIMEOUT)
    except asyncio.TimeoutError:
        logging.warning("Timeout while processing %s (>%ss)", slug, PARSER_TASK_TIMEOUT)
        return {"collection": slug, "floor_price": None, "top_offer": None, "loss_percent": None, "floor_price_usdt": None}
    except Exception as e:
        logging.exception("Error while processing %s: %s", slug, e)
        return {"collection": slug, "floor_price": None, "top_offer": None, "loss_percent": None, "floor_price_usdt": None}

async def init_clients():
    global _clients, _clients_inited, _fee_cache
    # Re-init if never inited OR clients got closed/cleared
    if _clients_inited and _clients and not any(getattr(c, "is_closed", False) for c in _clients):
        # Clients are alive — nothing to do
        return
    # (Re)create a fresh client pool
    _clients = [await _make_client()]
    _clients_inited = True

    # загрузка кеша (idempotent)
    _fee_cache.update(_load_fee_cache(FEE_CACHE_FILE))

def pick_client() -> httpx.AsyncClient:
    if not _clients:
        # Shouldn't happen if init_clients() is called, but be defensive.
        raise RuntimeError("HTTP client pool is empty; call init_clients() first.")
    return random.choice(_clients)

async def close_clients():
    global _clients, _clients_inited
    try:
        await asyncio.gather(*[c.aclose() for c in _clients if c is not None])
    finally:
        # IMPORTANT: allow next iteration to create fresh clients
        _clients.clear()
        _clients_inited = False

# ===================== Запросы =====================

async def fetch_json(
    url: str,
    params: Optional[dict],
    kind: Optional[str],
    timeout_override: Optional[httpx.Timeout] = None,
    overall_timeout_sec: Optional[float] = None,
) -> Optional[object]:
    client = pick_client()
    headers = {"User-Agent": random_user_agent()}
    t0 = time.perf_counter()
    try:
        if overall_timeout_sec is not None:
            async with asyncio.timeout(overall_timeout_sec):
                if timeout_override is not None:
                    r = await client.get(url, params=params, headers=headers, timeout=timeout_override)
                else:
                    r = await client.get(url, params=params, headers=headers)
        else:
            if timeout_override is not None:
                r = await client.get(url, params=params, headers=headers, timeout=timeout_override)
            else:
                r = await client.get(url, params=params, headers=headers)

        elapsed = time.perf_counter() - t0
        if kind:
            await record_metric(kind, elapsed)
        if r.status_code >= 400:
            return None
        return r.json()
    except Exception:
        elapsed = time.perf_counter() - t0
        if kind:
            await record_metric(kind, elapsed)
        return None

# ===================== Мульти-escrow =====================

async def fetch_multi_escrow(slugs: list[str]) -> Dict[str, dict]:
    """
    Возвращает mapping: slug -> escrow_results (как escrow["results"] одиночного).
    Пишет в bulk_debug/*.json сырой ответ и сводку (present/missing).
    """
    if not slugs:
        return {}
    symbols = ",".join(slugs)
    url = MULTI_ESCROW_STATS_URL_TPL.format(symbols=quote(symbols, safe=""))
    raw = None
    out: Dict[str, dict] = {}
    try:
        raw = await fetch_json(url, ESCROW_COMMON_PARAMS, kind="escrow")

        if isinstance(raw, list):
            for obj in raw:
                sym = obj.get("symbol") or obj.get("collectionSymbol")
                if sym:
                    out[sym] = obj
        elif isinstance(raw, dict):
            arr = raw.get("results")
            if isinstance(arr, list):
                for obj in arr:
                    sym = obj.get("symbol") or obj.get("collectionSymbol")
                    if sym:
                        out[sym] = obj

        # DEBUG DUMP: сырое + мета
        await _debug_dump_bulk_payload(
            f"multi_{len(slugs)}",
            {
                "ts": now_iso(),
                "requested_symbols": slugs,
                "requested_count": len(slugs),
                "url": url,
                "params": ESCROW_COMMON_PARAMS,
                "raw_type": (type(raw).__name__ if raw is not None else None),
                "raw_size": (len(raw) if isinstance(raw, (list, dict)) else None),
                "normalized_count": len(out),
                "present_symbols": sorted(list(out.keys())),
                "missing_symbols": sorted([s for s in slugs if s not in out]),
                "raw": raw,  # полный сырой ответ для оффлайн-аналитики
            },
        )
        return out

    except Exception as e:
        # Даже при ошибке положим минимальный отчёт
        await _debug_dump_bulk_payload(
            "multi_error",
            {
                "ts": now_iso(),
                "requested_symbols": slugs,
                "url": url,
                "params": ESCROW_COMMON_PARAMS,
                "error": str(e),
                "raw": raw,
            },
        )
        return {}

# ===================== Crypto Ticker =====================

async def fetch_sol_usdt_price() -> Optional[Decimal]:
    """
    Возвращает Decimal курса SOLUSDT или None.
    """
    try:
        data = await fetch_json(CRYPTO_TICKER_URL, None, kind=None)
        if isinstance(data, dict):
            arr = data.get("results")
            if isinstance(arr, list):
                for obj in arr:
                    if (obj.get("symbol") or "").upper() == "SOLUSDT":
                        px = obj.get("price")
                        if px is not None:
                            return _dec(px)
    except Exception:
        pass
    return None

def format_usdt(value: Decimal) -> str:
    return f"{_round3(value)} USDT"

# ===================== Логика по коллекции (НЕ МЕНЯЛась) =====================

async def process_slug(
    slug: str,
    buyer_fee_pct: Decimal,
    taker_fee_pct: Decimal,
) -> dict:
    escrow_url = ESCROW_STATS_URL_TPL.format(slug=slug)

    # 1) Всегда тянем одиночный ESCROW
    escrow = await fetch_json(escrow_url, ESCROW_COMMON_PARAMS, kind="escrow")
    if not escrow or "results" not in escrow:
        return {"collection": slug, "floor_price": None, "top_offer": None, "loss_percent": None}

    esc = escrow["results"]

    # ====== FLOOR (UI-логика) ======
    with_fee  = esc.get("floorNFTWithFee") or {}   # в одиночном escrow бывает
    floor_nft = esc.get("floorNFT") or {}

    floor_lamports = with_fee.get("price") or floor_nft.get("price") or esc.get("floorPrice")
    if floor_lamports is None:
        return {"collection": slug, "floor_price": None, "top_offer": None, "loss_percent": None}

    list_price_sol = _to_sol_lamports(floor_lamports)
    listing_type = (with_fee.get("listingType") or floor_nft.get("listingType") or "") or ""
    royalty_bps_raw = int(
        (floor_nft.get("sellerFeeBasisPoints")
         if floor_nft.get("sellerFeeBasisPoints") is not None
         else with_fee.get("sellerFeeBasisPoints") or 0)
    )

    # Роялти, применённые к UI-флору (для поля 👑 и самой цены)
    applied_floor_royalty_pct = Decimal(0)

    # Предпочтение HOER для оффера
    hgo_lam  = _as_int_lamports(esc.get("highestGlobalOffer"))
    hoer_lam = _as_int_lamports(esc.get("highestOfferExcludingBuyerRoyalties"))

    # Нужно ли сходить в MMM?
    need_cache_any = not cache_has(slug)
    need_mmm_for_offer = (hoer_lam is not None and (hgo_lam is None or hoer_lam > hgo_lam))
    is_mmm_listing = "MMM" in str(listing_type).upper()

    # Для MMM-флора нам может понадобиться roy-параметры из кеша MMM
    cached_mmm = _fee_cache.get(slug, {}).get("mmm") if cache_has(slug) else None
    have_mmm_roy = bool(cached_mmm and ("buysideCreatorRoyaltyBp" in cached_mmm) and ("collectionSellerFeeBasisPoints" in cached_mmm))
    need_mmm_for_floor = (is_mmm_listing and not have_mmm_roy)

    pools = None
    if need_cache_any or need_mmm_for_offer or need_mmm_for_floor:
        pools_params = {
            "collectionSymbol": slug,
            "showInvalid": "false",
            "limit": 1,
            "offset": 0,
            "filterOnSide": 1,
            "hideExpired": "true",
            "fundingMode": 0,
            "direction": 1,
            "field": 5,
            "attributesMode": 0,
        }
        pools = await fetch_json(
            MMM_POOLS_URL,
            pools_params,
            kind="mmm",
            timeout_override=MMM_HTTPX_TIMEOUT,
            overall_timeout_sec=MMM_OVERALL_DEADLINE_SEC,
        )

    # Если сходили — сохраним ключевые MMM-поля в кеш
    mmm_info_for_cache = None
    if pools and isinstance(pools.get("results"), list) and pools["results"]:
        p0 = pools["results"][0]
        lp_fee_bps   = int(p0.get("lpFeeBp") or 0)
        coll_roy_bps = int(p0.get("collectionSellerFeeBasisPoints") or 0)
        roy_mult_bps = int(p0.get("buysideCreatorRoyaltyBp") or 0)
        mmm_info_for_cache = {
            "lpFeeBp": lp_fee_bps,
            "buysideCreatorRoyaltyBp": roy_mult_bps,
            "collectionSellerFeeBasisPoints": coll_roy_bps,
            "poolType": p0.get("poolType"),
            "curveType": p0.get("curveType"),
            "isMIP1": bool(p0.get("isMIP1")),
            "isOCP": bool(p0.get("isOCP")),
        }
        cached_mmm = mmm_info_for_cache  # для расчётов ниже
        have_mmm_roy = True

    # Рассчёт UI-флора
    if _is_native_me(listing_type):
        # Всегда добавляем полные роялти (как в UI ME) + buyer fee
        applied_floor_royalty_pct = Decimal(royalty_bps_raw) / Decimal(10000)
        ui_floor_sol = _round3(list_price_sol * (Decimal(1) + buyer_fee_pct + applied_floor_royalty_pct))
    elif is_mmm_listing:
        # Для MMM: если знаем roy с buy-side мультипликатором — прибавим, иначе только buyer fee
        if have_mmm_roy:
            coll_roy_pct = Decimal(cached_mmm["collectionSellerFeeBasisPoints"]) / Decimal(10000)
            roy_mult_pct = Decimal(cached_mmm["buysideCreatorRoyaltyBp"]) / Decimal(10000)
            applied_floor_royalty_pct = coll_roy_pct * roy_mult_pct
        else:
            applied_floor_royalty_pct = Decimal(0)
        ui_floor_sol = _round3(list_price_sol * (Decimal(1) + buyer_fee_pct + applied_floor_royalty_pct))
    else:
        # Любой другой листинг: только buyer fee
        applied_floor_royalty_pct = Decimal(0)
        ui_floor_sol = _round3(list_price_sol * (Decimal(1) + buyer_fee_pct))

    # ====== OFFER (orderbook/AMM) ======
    orderbook_net = None
    ob_raw_lam = hoer_lam if hoer_lam is not None else hgo_lam
    if ob_raw_lam:
        ob_gross_sol = _to_sol_lamports(ob_raw_lam)
        orderbook_net = _round3(ob_gross_sol * (Decimal(1) - taker_fee_pct))

    amm_net = None
    if pools and isinstance(pools.get("results"), list) and pools["results"]:
        p0 = pools["results"][0]
        spot_lamports = (
            (p0.get("sharedEscrowInfo") or {}).get("sharedEscrowBuysidePaymentAmount")
            or p0.get("spotPrice")
            or 0
        )
        spot = _to_sol_lamports(spot_lamports)
        lp_fee_bps   = int(p0.get("lpFeeBp") or 0)
        coll_roy_bps = int(p0.get("collectionSellerFeeBasisPoints") or 0)
        roy_mult_bps = int(p0.get("buysideCreatorRoyaltyBp") or 0)
        roy_pct = (Decimal(coll_roy_bps) / Decimal(10000)) * (Decimal(roy_mult_bps) / Decimal(10000))
        total_fee_pct = DEFAULT_TAKER_FEE_PCT + Decimal(lp_fee_bps)/Decimal(10000) + roy_pct
        amm_net = _round3(spot * (Decimal(1) - total_fee_pct))

    top_offer = None
    candidates = [x for x in (orderbook_net, amm_net) if x is not None]
    if candidates:
        top_offer = max(candidates)

    loss_percent = None
    if ui_floor_sol and ui_floor_sol != 0 and top_offer is not None:
        loss_percent = _round3(((ui_floor_sol - top_offer) / ui_floor_sol) * Decimal(100))

    # Кеширование базовой мета-информации (однократно)
    if need_cache_any:
        base_payload = {
            "slug": slug,
            "createdAt": now_iso(),
            "buyerFeePct": str(buyer_fee_pct),
            "takerFeePct": str(DEFAULT_TAKER_FEE_PCT),
            "listingType": listing_type,
            "sellerFeeBasisPoints": royalty_bps_raw,
            "mmm": mmm_info_for_cache or {},
        }
        await cache_put_if_absent(slug, base_payload)

    return {
        "collection": slug,
        "floor_price": ui_floor_sol,
        "top_offer": top_offer,
        "loss_percent": loss_percent,
        "buyer_royalty_pct": applied_floor_royalty_pct,
    }



async def process_slug_prefetched(
    slug: str,
    esc: dict,
    buyer_fee_pct: Decimal,
    taker_fee_pct: Decimal,
) -> dict:
    # ====== FLOOR (UI-логика) ======
    with_fee  = esc.get("floorNFTWithFee") or {}
    floor_nft = esc.get("floorNFT") or {}

    floor_lamports = with_fee.get("price") or floor_nft.get("price") or esc.get("floorPrice")
    if floor_lamports is None:
        return {"collection": slug, "floor_price": None, "top_offer": None, "loss_percent": None}

    list_price_sol = _to_sol_lamports(floor_lamports)
    listing_type = (with_fee.get("listingType") or floor_nft.get("listingType") or "") or ""
    royalty_bps_raw = int(
        (floor_nft.get("sellerFeeBasisPoints")
         if floor_nft.get("sellerFeeBasisPoints") is not None
         else with_fee.get("sellerFeeBasisPoints") or 0)
    )

    applied_floor_royalty_pct = Decimal(0)

    # Офферы: предпочитаем HOER
    hgo_lam  = _as_int_lamports(esc.get("highestGlobalOffer"))
    hoer_lam = _as_int_lamports(esc.get("highestOfferExcludingBuyerRoyalties"))

    need_cache_any = not cache_has(slug)
    need_mmm_for_offer = (hoer_lam is not None and (hgo_lam is None or hoer_lam > hgo_lam))
    is_mmm_listing = "MMM" in str(listing_type).upper()

    cached_mmm = _fee_cache.get(slug, {}).get("mmm") if cache_has(slug) else None
    have_mmm_roy = bool(cached_mmm and ("buysideCreatorRoyaltyBp" in cached_mmm) and ("collectionSellerFeeBasisPoints" in cached_mmm))
    need_mmm_for_floor = (is_mmm_listing and not have_mmm_roy)

    pools = None
    if need_cache_any or need_mmm_for_offer or need_mmm_for_floor:
        pools_params = {
            "collectionSymbol": slug,
            "showInvalid": "false",
            "limit": 1,
            "offset": 0,
            "filterOnSide": 1,
            "hideExpired": "true",
            "fundingMode": 0,
            "direction": 1,
            "field": 5,
            "attributesMode": 0,
        }
        pools = await fetch_json(
            MMM_POOLS_URL,
            pools_params,
            kind="mmm",
            timeout_override=MMM_HTTPX_TIMEOUT,
            overall_timeout_sec=MMM_OVERALL_DEADLINE_SEC,
        )

    mmm_info_for_cache = None
    if pools and isinstance(pools.get("results"), list) and pools["results"]:
        p0 = pools["results"][0]
        lp_fee_bps   = int(p0.get("lpFeeBp") or 0)
        coll_roy_bps = int(p0.get("collectionSellerFeeBasisPoints") or 0)
        roy_mult_bps = int(p0.get("buysideCreatorRoyaltyBp") or 0)
        mmm_info_for_cache = {
            "lpFeeBp": lp_fee_bps,
            "buysideCreatorRoyaltyBp": roy_mult_bps,
            "collectionSellerFeeBasisPoints": coll_roy_bps,
            "poolType": p0.get("poolType"),
            "curveType": p0.get("curveType"),
            "isMIP1": bool(p0.get("isMIP1")),
            "isOCP": bool(p0.get("isOCP")),
        }
        cached_mmm = mmm_info_for_cache
        have_mmm_roy = True

    # Рассчёт UI-флора
    if _is_native_me(listing_type):
        applied_floor_royalty_pct = Decimal(royalty_bps_raw) / Decimal(10000)
        ui_floor_sol = _round3(list_price_sol * (Decimal(1) + buyer_fee_pct + applied_floor_royalty_pct))
    elif is_mmm_listing:
        if have_mmm_roy:
            coll_roy_pct = Decimal(cached_mmm["collectionSellerFeeBasisPoints"]) / Decimal(10000)
            roy_mult_pct = Decimal(cached_mmm["buysideCreatorRoyaltyBp"]) / Decimal(10000)
            applied_floor_royalty_pct = coll_roy_pct * roy_mult_pct
        else:
            applied_floor_royalty_pct = Decimal(0)
        ui_floor_sol = _round3(list_price_sol * (Decimal(1) + buyer_fee_pct + applied_floor_royalty_pct))
    else:
        applied_floor_royalty_pct = Decimal(0)
        ui_floor_sol = _round3(list_price_sol * (Decimal(1) + buyer_fee_pct))

    # ====== OFFER ======
    orderbook_net = None
    ob_raw_lam = hoer_lam if hoer_lam is not None else hgo_lam
    if ob_raw_lam:
        ob_gross_sol = _to_sol_lamports(ob_raw_lam)
        orderbook_net = _round3(ob_gross_sol * (Decimal(1) - taker_fee_pct))

    amm_net = None
    if pools and isinstance(pools.get("results"), list) and pools["results"]:
        p0 = pools["results"][0]
        spot_lamports = (
            (p0.get("sharedEscrowInfo") or {}).get("sharedEscrowBuysidePaymentAmount")
            or p0.get("spotPrice")
            or 0
        )
        spot = _to_sol_lamports(spot_lamports)
        lp_fee_bps   = int(p0.get("lpFeeBp") or 0)
        coll_roy_bps = int(p0.get("collectionSellerFeeBasisPoints") or 0)
        roy_mult_bps = int(p0.get("buysideCreatorRoyaltyBp") or 0)
        roy_pct = (Decimal(coll_roy_bps) / Decimal(10000)) * (Decimal(roy_mult_bps) / Decimal(10000))
        total_fee_pct = DEFAULT_TAKER_FEE_PCT + Decimal(lp_fee_bps)/Decimal(10000) + roy_pct
        amm_net = _round3(spot * (Decimal(1) - total_fee_pct))

    top_offer = None
    candidates = [x for x in (orderbook_net, amm_net) if x is not None]
    if candidates:
        top_offer = max(candidates)

    loss_percent = None
    if ui_floor_sol and ui_floor_sol != 0 and top_offer is not None:
        loss_percent = _round3(((ui_floor_sol - top_offer) / ui_floor_sol) * Decimal(100))

    if need_cache_any:
        base_payload = {
            "slug": slug,
            "createdAt": now_iso(),
            "buyerFeePct": str(buyer_fee_pct),
            "takerFeePct": str(DEFAULT_TAKER_FEE_PCT),
            "listingType": listing_type,
            "sellerFeeBasisPoints": royalty_bps_raw,
            "mmm": mmm_info_for_cache or {},
        }
        await cache_put_if_absent(slug, base_payload)

    return {
        "collection": slug,
        "floor_price": ui_floor_sol,
        "top_offer": top_offer,
        "loss_percent": loss_percent,
        "buyer_royalty_pct": applied_floor_royalty_pct,
    }



# ===================== ПУБЛИЧНЫЕ ФУНКЦИИ ДЛЯ ИМПОРТА =====================

async def gather_collections_data(slugs: Optional[list[str]] = None) -> list[dict]:
    """
    Асинхронно запускает весь процесс и возвращает результаты как список словарей.
    Если slugs не указан, берёт из SLUGS_FILE.
    Не пишет файл и ничего не печатает.
    """
    start = time.perf_counter()

    if slugs is None:
        slugs = read_lines(SLUGS_FILE)
    if not slugs:
        return []

    await init_clients()

    sem = asyncio.Semaphore(CONCURRENCY)
    buyer_fee = DEFAULT_BUYER_FEE_PCT
    taker_fee = DEFAULT_TAKER_FEE_PCT

    sol_usdt = await fetch_sol_usdt_price()
    multi_map = await fetch_multi_escrow(slugs)

    results: list[dict] = []

    async def bound_process_prefetched(slug: str, esc: dict):
        async with sem:
            return await process_slug_prefetched(slug, esc, buyer_fee, taker_fee)

    async def bound_process_fetch(slug: str):
        async with sem:
            return await process_slug(slug, buyer_fee, taker_fee)

    tasks = []
    for slug in slugs:
        esc = multi_map.get(slug)
        if esc is not None:
            tasks.append(asyncio.create_task(_wrap_with_timeout(slug, bound_process_prefetched(slug, esc))))
        else:
            tasks.append(asyncio.create_task(_wrap_with_timeout(slug, bound_process_fetch(slug))))

    for coro in asyncio.as_completed(tasks):
        try:
            res = await coro
        except Exception as e:
            logging.exception("Task failed in as_completed loop: %s", e)
            continue
        floor_price_usdt = None
        if res["floor_price"] is not None and sol_usdt is not None:
            try:
                floor_dec = res["floor_price"] if isinstance(res["floor_price"], Decimal) else Decimal(str(res["floor_price"]))
                floor_usd_val = floor_dec * sol_usdt
                floor_price_usdt = format_usdt(floor_usd_val)
            except Exception:
                floor_price_usdt = None

        results.append({
            "collection": res["collection"],
            "floor_price": decimal_to_float(res["floor_price"]),
            "top_offer": decimal_to_float(res["top_offer"]),
            "loss_percent": decimal_to_float(res["loss_percent"]),
            "floor_price_usdt": floor_price_usdt,
            "buyer_royalty_pct": decimal_to_float(res.get("buyer_royalty_pct")), 
        })

    results.sort(key=lambda x: x["collection"])

    try:
        await flush_fee_cache()
    finally:
        await close_clients()

    _ = time.perf_counter() - start  # время пригодится, если захотите вернуть метрики
    return results


def get_collections_data(slugs: Optional[list[str]] = None) -> list[dict]:
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(gather_collections_data(slugs))
    # Уже внутри работающего event loop — подскажем корректное использование
    raise RuntimeError("get_collections_data() вызвана из работающего event loop. Используйте: await gather_collections_data(...).")


# ===================== MAIN (CLI) =====================

async def runner():
    start = time.perf_counter()

    slugs = read_lines(SLUGS_FILE)
    if not slugs:
        print(f"{0.000:.3f} {0.000:.3f} {0.000:.3f} {0.000:.3f} {0.000:.3f} {0.000:.3f} {0.000:.3f}")
        return

    await init_clients()

    sem = asyncio.Semaphore(CONCURRENCY)
    buyer_fee = DEFAULT_BUYER_FEE_PCT
    taker_fee = DEFAULT_TAKER_FEE_PCT

    # 0) курс SOLUSDT
    sol_usdt = await fetch_sol_usdt_price()

    # 1) Пытаемся забрать ВСЕ escrow одним мультизапросом
    multi_map = await fetch_multi_escrow(slugs)  # slug -> escrow_results (как escrow["results"])

    results = []

    async def bound_process_prefetched(slug: str, esc: dict):
        async with sem:
            return await process_slug_prefetched(slug, esc, buyer_fee, taker_fee)

    async def bound_process_fetch(slug: str):
        async with sem:
            return await process_slug(slug, buyer_fee, taker_fee)

    tasks = []
    for slug in slugs:
        esc = multi_map.get(slug)
        if esc is not None:
            tasks.append(asyncio.create_task(_wrap_with_timeout(slug, bound_process_prefetched(slug, esc))))
        else:
            tasks.append(asyncio.create_task(_wrap_with_timeout(slug, bound_process_fetch(slug))))

    for coro in asyncio.as_completed(tasks):
        try:
            res = await coro
        except Exception as e:
            logging.exception("Task failed in as_completed loop: %s", e)
            continue

        # конвертация флора в USDT (как строка), если возможно
        floor_price_usdt = None
        if res["floor_price"] is not None and sol_usdt is not None:
            try:
                floor_dec = res["floor_price"] if isinstance(res["floor_price"], Decimal) else Decimal(str(res["floor_price"]))
                floor_usd_val = floor_dec * sol_usdt
                floor_price_usdt = format_usdt(floor_usd_val)
            except Exception:
                floor_price_usdt = None

        results.append({
            "collection": res["collection"],
            "floor_price": decimal_to_float(res["floor_price"]),
            "top_offer": decimal_to_float(res["top_offer"]),
            "loss_percent": decimal_to_float(res["loss_percent"]),
            "floor_price_usdt": floor_price_usdt,  # <- новая строка
        })

    results.sort(key=lambda x: x["collection"])

    with open(OUTPUT_JSON, "w", encoding="utf-8") as f:
        json.dump(results, f, ensure_ascii=False, separators=(",", ":"), indent=2)

    await flush_fee_cache()
    await close_clients()

    elapsed = time.perf_counter() - start

    escrow_avg = (_metrics["escrow_sum"] / _metrics["escrow_cnt"]) if _metrics["escrow_cnt"] else 0.0
    mmm_avg    = (_metrics["mmm_sum"] / _metrics["mmm_cnt"]) if _metrics["mmm_cnt"] else 0.0
    escrow_min = _metrics["escrow_min"] if _metrics["escrow_min"] is not None else 0.0
    escrow_max = _metrics["escrow_max"] if _metrics["escrow_max"] is not None else 0.0
    mmm_min    = _metrics["mmm_min"] if _metrics["mmm_min"] is not None else 0.0
    mmm_max    = _metrics["mmm_max"] if _metrics["mmm_max"] is not None else 0.0

    print(f"{elapsed:.3f} {escrow_avg:.3f} {mmm_avg:.3f} {escrow_min:.3f} {escrow_max:.3f} {mmm_min:.3f} {mmm_max:.3f}")
    print(f"escrow_calls={_metrics['escrow_cnt']} mmm_calls={_metrics['mmm_cnt']}")



# ===================== Adapter: transform to bot format + run_snapshot =====================

def _safe_float(x):
    try:
        if x is None:
            return None
        if isinstance(x, Decimal):
            return float(x)
        return float(str(x))
    except Exception:
        return None

def to_bot_format(items: list[dict], sol_usdt: Optional[Decimal] = None) -> list[dict]:
    out: list[dict] = []
    rate = _safe_float(sol_usdt) if sol_usdt is not None else None
    for it in items:
        slug = str(it.get("collection") or "")
        floor_sol = _safe_float(it.get("floor_price"))
        offer_sol = _safe_float(it.get("top_offer"))
        diff_pct = _safe_float(it.get("loss_percent"))

        # NEW: роялти из доли в проценты
        buyer_roy_pct = _safe_float(it.get("buyer_royalty_pct"))
        royalty_percent = round(buyer_roy_pct * 100.0, 2) if buyer_roy_pct is not None else None

        price_usd = None
        offer_usd = None
        if rate is not None and floor_sol is not None:
            price_usd = round(floor_sol * rate, 2)
        if rate is not None and offer_sol is not None:
            offer_usd = round(offer_sol * rate, 2)

        out.append({
            "collection": slug or "Unknown",
            "slug": slug or None,
            "price": price_usd,
            "list": floor_sol,
            "offer": offer_sol,
            "difference_percent": diff_pct,
            "link": f"https://magiceden.io/marketplace/{slug}" if slug else None,
            "symbol": "SOL",
            "offer_usd": offer_usd,
            "royalty_percent": royalty_percent,  # ← добавить
        })
    out.sort(key=lambda d: (d.get("price") is None, -(d.get("price") or 0.0)))
    return out



async def run_snapshot(
    max_pages: int = 1,
    batch_size: int = 100,
    slug_file: Optional[str] = None,
    get_proxy=None,
    on_bad_proxy=None,
) -> list[dict]:
    """Совместимая с bot.run_snapshot обёртка.
    Теперь учитывает max_pages:
      1 → первые 100 коллекций,
      2 → первые 200,
      3 → первые 300.
    Всё свыше 3 clamped до 3.
    """
    # --- интерпретация max_pages ---
    try:
        pages = int(max_pages)
    except Exception:
        pages = 1
    pages = max(1, min(3, pages))  # clamp [1..3]
    limit = 100 * pages

    await init_clients()
    start = time.perf_counter()

    try:
        # 0) читаем и режем список коллекций
        all_slugs = read_lines(slug_file or SLUGS_FILE)
        if not all_slugs:
            return []

        # сохраняем порядок, убираем дубли в пределах лимита
        seen = set()
        slugs_capped: list[str] = []
        for s in all_slugs:
            if s in seen:
                continue
            seen.add(s)
            slugs_capped.append(s)
            if len(slugs_capped) >= limit:
                break

        # 1) мульти-escrow для ускорения
        multi_map = await fetch_multi_escrow(slugs_capped)

        sem = asyncio.Semaphore(CONCURRENCY)
        buyer_fee = DEFAULT_BUYER_FEE_PCT
        taker_fee = DEFAULT_TAKER_FEE_PCT
        results: list[dict] = []

        async def bound_prefetched(slug: str, esc: dict):
            async with sem:
                return await process_slug_prefetched(slug, esc, buyer_fee, taker_fee)

        async def bound_fetch(slug: str):
            async with sem:
                return await process_slug(slug, buyer_fee, taker_fee)

        tasks = []
        for slug in slugs_capped:
            esc = multi_map.get(slug)
            if esc is not None:
                tasks.append(asyncio.create_task(_wrap_with_timeout(slug, bound_prefetched(slug, esc))))
            else:
                tasks.append(asyncio.create_task(_wrap_with_timeout(slug, bound_fetch(slug))))

        for coro in asyncio.as_completed(tasks):
            try:
                res = await coro
            except Exception as e:
                logging.exception("Task failed in as_completed loop: %s", e)
                continue
            results.append({
                "collection": res["collection"],
                "floor_price": decimal_to_float(res["floor_price"]),
                "top_offer": decimal_to_float(res["top_offer"]),
                "loss_percent": decimal_to_float(res["loss_percent"]),
                "buyer_royalty_pct": decimal_to_float(res.get("buyer_royalty_pct")),
            })

        # 2) конвертируем к формату бота (нужен курс SOLUSDT)
        sol_rate = await fetch_sol_usdt_price()
        bot_list = to_bot_format(results, sol_rate)
        return bot_list

    finally:
        try:
            await flush_fee_cache()
        except Exception:
            pass
        try:
            await close_clients()
        except Exception:
            pass

def main():
    try:
        asyncio.run(runner())
    except KeyboardInterrupt:
        print("0.000 0.000 0.000 0.000 0.000 0.000 0.000")
        print("escrow_calls=0 mmm_calls=0")

if __name__ == "__main__":
    main()