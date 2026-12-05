import re
from typing import Literal, Optional
from urllib.parse import urlparse, urlunparse

import requests

_URL_QUERY_RE = re.compile(r'(https?://[^\s\'"\)]+?)\?[^\s\'"\)]+')


def ensure_scheme(url: str, scheme: Literal['http', 'https']) -> str:
    return urlunparse(urlparse(url)._replace(scheme=scheme))


def compact_url(url: str) -> str:
    return url.split('?', 1)[0]


def compact_exc(exc: Exception) -> str:
    return _URL_QUERY_RE.sub(r'\1?<...>', repr(exc))


def is_http_status(exc: Optional[BaseException], code: int) -> bool:
    return (
        isinstance(exc, requests.HTTPError)
        and exc.response is not None
        and exc.response.status_code == code
    )
