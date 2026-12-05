from __future__ import annotations

import time
from typing import Optional, TypeVar

import aiohttp
import requests
from loguru import logger
from reactivex import Observable, abc

from blrec.bili.live import Live
from blrec.utils import operators as utils_ops
from blrec.utils.mixins import AsyncCooperationMixin

__all__ = ('ConnectionErrorHandler',)

_T = TypeVar('_T')
_CONN_ERRORS = (aiohttp.ClientConnectionError, requests.exceptions.ConnectionError)


class ConnectionErrorHandler(AsyncCooperationMixin):
    def __init__(
        self,
        live: Live,
        *,
        disconnection_timeout: Optional[int] = None,
        check_interval: int = 3,
    ) -> None:
        super().__init__()
        self._live = live
        self.disconnection_timeout = disconnection_timeout or 600
        self.check_interval = check_interval

    def __call__(self, source: Observable[_T]) -> Observable[_T]:
        return self._handle(source).pipe(utils_ops.retry(should_retry=self._should_retry))

    def _handle(self, source: Observable[_T]) -> Observable[_T]:
        def on_error(observer: abc.ObserverBase[_T], exc: Exception) -> None:
            if isinstance(exc, _CONN_ERRORS):
                logger.warning(repr(exc))
                if not self._wait_for_connection_error():
                    observer.on_completed()
                    return
            observer.on_error(exc)

        return utils_ops.pipe_operator(source, on_error=on_error)

    def _should_retry(self, exc: Exception) -> bool:
        return isinstance(exc, _CONN_ERRORS)

    def _wait_for_connection_error(self) -> bool:
        timeout = self.disconnection_timeout
        logger.info(f'Waiting {timeout} seconds for connection recovery... ')
        timebase = time.monotonic()
        while not self._call_coroutine(self._live.check_connectivity()):
            if timeout is not None and time.monotonic() - timebase > timeout:
                logger.error(f'Connection not recovered in {timeout} seconds')
                return False
            time.sleep(self.check_interval)
        logger.info('Connection recovered')
        return True
