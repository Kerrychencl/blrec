from __future__ import annotations

import asyncio
import re
import time
from typing import Optional, TypeVar

import aiohttp
import requests
import urllib3
from loguru import logger
from reactivex import Observable, abc
from reactivex import operators as ops

from blrec.core import operators as core_ops
from blrec.utils import operators as utils_ops

__all__ = ('RequestExceptionHandler',)


_T = TypeVar('_T')
_URL_QUERY_RE = re.compile(r'(https?://[^\s\'"\)]+?)\?[^\s\'"\)]+')
_404_BACKOFF_STEPS = (1.0, 2.0, 3.0, 5.0)


def _compact_exc_repr(exc: Exception) -> str:
    return _URL_QUERY_RE.sub(r'\1?<...>', repr(exc))


def _http_status_and_path(exc: Exception) -> tuple[Optional[int], str]:
    if isinstance(exc, requests.HTTPError) and exc.response is not None:
        status = exc.response.status_code
        url = exc.response.url or ''
        return status, url.split('?', 1)[0]
    return None, ''


class RequestExceptionHandler:
    def __init__(self, stream_url_resolver: core_ops.StreamURLResolver) -> None:
        self._stream_url_resolver = stream_url_resolver
        self._last_retry_time = time.monotonic()
        self._consecutive_404: int = 0
        self._last_404_stream_dir: str = ''

    def __call__(self, source: Observable[_T]) -> Observable[_T]:
        return self._handle(source).pipe(
            ops.do_action(on_error=self._before_retry),
            utils_ops.retry(should_retry=self._should_retry),
        )

    def _handle(self, source: Observable[_T]) -> Observable[_T]:
        def subscribe(
            observer: abc.ObserverBase[_T],
            scheduler: Optional[abc.SchedulerBase] = None,
        ) -> abc.DisposableBase:
            def on_next(item: _T) -> None:
                self._consecutive_404 = 0
                self._last_404_stream_dir = ''
                observer.on_next(item)

            def on_error(exc: Exception) -> None:
                now = time.monotonic()
                status, path = _http_status_and_path(exc)
                # Group 404s by stream name directory so rotating CDNs still deduplicate
                stream_key = path.rsplit('/', 2)[-2] if path.count('/') >= 2 else path

                if status == 404:
                    if now - self._last_retry_time > 30.0 or stream_key != self._last_404_stream_dir:
                        self._consecutive_404 = 1
                        self._last_404_stream_dir = stream_key
                    else:
                        self._consecutive_404 += 1
                    path_lower = path.lower()
                    if (
                        self._consecutive_404 >= 2
                        and ('_prohevc' in path_lower or 'hevc' in path_lower)
                    ):
                        self._stream_url_resolver.mark_hevc_404(900.0, stream_key=path)
                    compact = _compact_exc_repr(exc)
                    if self._consecutive_404 in (1, 5) or self._consecutive_404 % 10 == 0:
                        logger.warning(f'{compact} (x{self._consecutive_404})')
                    else:
                        logger.debug(f'{compact} (x{self._consecutive_404})')
                else:
                    self._consecutive_404 = 0
                    self._last_404_stream_dir = ''
                    try:
                        raise exc
                    except requests.exceptions.RequestException:  # XXX: ConnectionError
                        logger.warning(_compact_exc_repr(exc))
                    except urllib3.exceptions.HTTPError:
                        logger.warning(_compact_exc_repr(exc))
                    except asyncio.exceptions.TimeoutError:
                        logger.warning(_compact_exc_repr(exc))
                    except aiohttp.ClientError:
                        logger.warning(_compact_exc_repr(exc))
                    except Exception:
                        pass

                if self._should_retry(exc):
                    if status == 404 and self._consecutive_404 > 0:
                        idx = min(self._consecutive_404 - 1, len(_404_BACKOFF_STEPS) - 1)
                        target_delay = _404_BACKOFF_STEPS[idx]
                    else:
                        target_delay = 1.0
                    elapsed = now - self._last_retry_time
                    if elapsed < target_delay:
                        time.sleep(target_delay - elapsed)
                    self._last_retry_time = time.monotonic()

                observer.on_error(exc)

            return source.subscribe(
                on_next, on_error, observer.on_completed, scheduler=scheduler
            )

        return Observable(subscribe)

    def _should_retry(self, exc: Exception) -> bool:
        if isinstance(
            exc,
            (
                requests.exceptions.RequestException,  # XXX: ConnectionError
                urllib3.exceptions.HTTPError,
                asyncio.exceptions.TimeoutError,
                aiohttp.ClientError,
            ),
        ):
            return True
        else:
            return False

    def _before_retry(self, exc: Exception) -> None:
        if isinstance(
            exc, requests.exceptions.HTTPError
        ) and exc.response is not None and exc.response.status_code in (403, 404):
            self._stream_url_resolver.reset()
            self._stream_url_resolver.rotate_routes()
