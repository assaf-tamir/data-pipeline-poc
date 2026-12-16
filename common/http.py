"""HTTP session with retries, shared by producers and batch extract (no Kafka dependency)."""

from __future__ import annotations

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


def http_session(retries: int = 3) -> requests.Session:
    """Session that retries connection errors, 429 and 5xx with exponential backoff.

    Public APIs (OpenBus, ThreatFox, ip-api) fail transiently; one retry layer here keeps
    the producers from dying on a single bad response.
    """
    retry = Retry(
        total=retries,
        backoff_factor=1.0,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=None,  # also retry POST: our POSTs are read-only queries
        raise_on_status=False,
    )
    session = requests.Session()
    adapter = HTTPAdapter(max_retries=retry)
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session
