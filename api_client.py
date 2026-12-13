"""Requetes OpenAQ avec delai maximal et nouvelles tentatives."""
import time
import requests


def requete_api(url, headers, params=None, timeout=60):
    for tentative in range(5):
        try:
            response = requests.get(url, headers=headers, params=params, timeout=timeout)
        except (requests.ConnectionError, requests.Timeout):
            if tentative == 4:
                raise
            time.sleep(2 ** tentative)
            continue
        if response.status_code == 429 or 500 <= response.status_code < 600:
            if tentative == 4:
                response.raise_for_status()
            attente = 2 ** tentative
            for nom in ("Retry-After", "x-ratelimit-reset") if response.status_code == 429 else ("Retry-After",):
                try:
                    delai = float(response.headers[nom])
                    # OpenAQ documente aussi un nombre de secondes avant le reset.
                    if 0 <= delai <= 3600:
                        attente = max(attente, delai)
                except (KeyError, TypeError, ValueError):
                    pass
            print(f"API HTTP {response.status_code} : nouvelle tentative dans {attente:g} s")
            time.sleep(attente)
            continue
        response.raise_for_status()  # 401, 403, 404, 422 : pas de retry
        return response.json()
