import logging
import random
import time

import requests

from meteo import config

log = logging.getLogger(__name__)

RETRY_STATUS = {429, 500, 502, 503, 504}


class ApiError(Exception):
    pass


def backoff_delay(attempt):
    return min(60, 2 ** attempt) + random.uniform(0, 1)


def retry_after_delay(response):
    value = response.headers.get("Retry-After")
    if not value:
        return None
    try:
        return min(float(value), 300)
    except ValueError:
        return None


def get_json(url, params, timeout=None, max_retries=None, session=None, sleep=time.sleep):
    timeout = timeout or config.HTTP_TIMEOUT
    if max_retries is None:
        max_retries = config.HTTP_MAX_RETRIES
    http = session or requests

    for attempt in range(max_retries + 1):
        try:
            response = http.get(url, params=params, timeout=timeout)
        except (requests.ConnectionError, requests.Timeout) as exc:
            error = f"erreur réseau ({exc.__class__.__name__})"
            delay = backoff_delay(attempt)
        else:
            if response.status_code == 200:
                return response.json()
            if response.status_code not in RETRY_STATUS:
                raise ApiError(f"HTTP {response.status_code} : {response.text[:200]}")
            error = f"HTTP {response.status_code}"
            delay = retry_after_delay(response) or backoff_delay(attempt)

        if attempt < max_retries:
            log.warning("%s sur %s, tentative %d/%d dans %.1f s", error, url, attempt + 1, max_retries, delay)
            sleep(delay)

    raise ApiError(f"{url} : échec après {max_retries + 1} essais ({error})")
