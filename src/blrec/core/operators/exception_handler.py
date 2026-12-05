from __future__ import annotations

import errno
from typing import TypeVar

from loguru import logger
from reactivex import Observable, abc

from blrec.bili.exceptions import LiveRoomEncrypted, LiveRoomHidden, LiveRoomLocked
from blrec.exception.helpers import format_exception
from blrec.utils import operators as utils_ops
from blrec.utils.mixins import AsyncCooperationMixin

__all__ = ('ExceptionHandler',)

_T = TypeVar('_T')
_FATAL_ROOM_ERRORS = (
    (LiveRoomHidden, 'The live room has been hidden!'),
    (LiveRoomLocked, 'The live room has been locked!'),
    (LiveRoomEncrypted, 'The live room has been encrypted!'),
)


class ExceptionHandler(AsyncCooperationMixin):
    def __call__(self, source: Observable[_T]) -> Observable[_T]:
        def on_error(observer: abc.ObserverBase[_T], exc: Exception) -> None:
            self._submit_exception(exc)
            if isinstance(exc, OSError):
                logger.critical('{}\n{}', repr(exc), format_exception(exc))
                if exc.errno == errno.ENOSPC:
                    observer.on_completed()
                    return
            else:
                for err_cls, msg in _FATAL_ROOM_ERRORS:
                    if isinstance(exc, err_cls):
                        logger.error(msg)
                        observer.on_completed()
                        return
            observer.on_error(exc)

        return utils_ops.pipe_operator(source, on_error=on_error).pipe(utils_ops.retry(delay=1))
