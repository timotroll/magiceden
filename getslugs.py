#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
Скрипт получает список коллекций с Magic Eden (Solana) и сохраняет слаги в TXT.
По умолчанию: пишет в файл 'collection_slugs.txt', берёт максимум данных, шагая offset'ом.
Можно скорректировать параметры в константах ниже.
"""

import json
import time
from urllib import request, parse, error
from collections import OrderedDict
from typing import List

BASE_URL = "https://stats-mainnet.magiceden.io/collection_stats/search/solana"

# Параметры запроса из Вашей ссылки:
DEFAULT_PARAMS = {
    "window": "1d",
    "limit": 300,                 # Размер страницы
    "offset": 0,                  # Будет перезаписываться в цикле пагинации
    "sort": "volume",
    "direction": "desc",
    "filter[timeWindow]": "1d",
    "filter[collectionType]": "all",
    "filter[sortColumn]": "volume",
    "filter[sortDirection]": "desc",
    "filter[qc][isVerified]": "true",
    "filter[qc][minOwnerCount]": "30",
    "filter[qc][minTxns]": "5",
    "filter[verifiedOnly]": "true",
}

OUTPUT_PATH = "collection_slugs.txt"
REQUEST_TIMEOUT = 20           # сек
RETRY_COUNT = 3
RETRY_BACKOFF_SEC = 1.5        # экспоненциально: 1.5, 2.25, 3.375 ...


def fetch_page(offset: int, limit: int) -> List[dict]:
    """Возвращает список объектов коллекций для одной страницы (offset/limit)."""
    params = DEFAULT_PARAMS.copy()
    params["offset"] = offset
    params["limit"] = limit

    query = parse.urlencode(params, doseq=True)
    url = f"{BASE_URL}?{query}"

    headers = {
        "User-Agent": "Mozilla/5.0 (compatible; ME-SlugsFetcher/1.0)"
    }
    req = request.Request(url, headers=headers)

    last_err = None
    backoff = RETRY_BACKOFF_SEC

    for _ in range(RETRY_COUNT):
        try:
            with request.urlopen(req, timeout=REQUEST_TIMEOUT) as resp:
                if resp.status != 200:
                    raise error.HTTPError(url, resp.status, resp.reason, resp.headers, None)
                data = resp.read()
                parsed = json.loads(data.decode("utf-8"))
                if not isinstance(parsed, list):
                    raise ValueError("Непредвиденный формат ответа: ожидается JSON-массив.")
                return parsed
        except (error.HTTPError, error.URLError, TimeoutError, json.JSONDecodeError, ValueError) as e:
            last_err = e
            time.sleep(backoff)
            backoff *= 1.5

    raise RuntimeError(f"Не удалось получить данные после {RETRY_COUNT} попыток: {last_err}")


def main():
    offset = 0
    limit = int(DEFAULT_PARAMS["limit"])
    seen = OrderedDict()  # для сохранения порядка и устранения дублей

    while True:
        page = fetch_page(offset, limit)
        if not page:
            break

        for item in page:
            slug = item.get("collectionId") or item.get("collectionSymbol")
            if isinstance(slug, str) and slug.strip():
                seen.setdefault(slug.strip(), True)

        # Если пришло меньше, чем limit — дальше данных нет
        if len(page) < limit:
            break

        offset += limit

    slugs = list(seen.keys())

    with open(OUTPUT_PATH, "w", encoding="utf-8") as f:
        for s in slugs:
            f.write(s + "\n")

    print(f"Готово. Найдено {len(slugs)} слагов. Файл: {OUTPUT_PATH}")


if __name__ == "__main__":
    main()
