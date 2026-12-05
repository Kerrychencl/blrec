from __future__ import annotations

import time
from typing import Callable, Optional, Tuple, TypeVar

from reactivex import Observable, Subject, abc

from blrec.bili.live import Live
from blrec.utils.mixins import AsyncCooperationMixin
from blrec.utils.operators import pipe_operator

__all__ = ('RecordingMonitor',)

_T = TypeVar('_T')


class RecordingMonitor(AsyncCooperationMixin):
    def __init__(
        self,
        live: Live,
        duration_provider: Callable[..., float],
        duration_updated: Observable[float],
    ) -> None:
        super().__init__()
        self._live = live
        self._duration_provider = duration_provider
        self._duration_updated = duration_updated
        self._duration_subscription: Optional[abc.DisposableBase] = None
        self._interrupted: Subject[Tuple[float, float]] = Subject()
        self._recovered: Subject[float] = Subject()

    @property
    def interrupted(self) -> Observable[Tuple[float, float]]:
        return self._interrupted

    @property
    def recovered(self) -> Observable[float]:
        return self._recovered

    def _on_duration_updated(self, duration: float) -> None:
        self._recovered.on_next(time.time())
        assert self._duration_subscription is not None
        self._duration_subscription.dispose()
        self._duration_subscription = None

    def __call__(self, source: Observable[_T]) -> Observable[_T]:
        recording = False
        failed_count = 0

        def on_next(observer: abc.ObserverBase[_T], item: _T) -> None:
            nonlocal recording, failed_count
            recording = True
            if failed_count >= 1:
                if self._duration_subscription is not None:
                    self._duration_subscription.dispose()
                self._duration_subscription = self._duration_updated.subscribe(self._on_duration_updated)
            failed_count = 0
            observer.on_next(item)

        def on_error(observer: abc.ObserverBase[_T], exc: Exception) -> None:
            nonlocal failed_count
            if recording:
                failed_count += 1
                if failed_count == 1:
                    self._interrupted.on_next((time.time(), self._duration_provider()))
            observer.on_error(exc)

        return pipe_operator(source, on_next, on_error=on_error)
