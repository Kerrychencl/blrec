from __future__ import annotations

from typing import Sized

from reactivex import Observable, abc

from blrec.utils.mixins import bind_properties
from blrec.utils.operators import pipe_operator

from ..statistics import Statistics

__all__ = ('SizedStatistics',)


class SizedStatistics:
    def __init__(self) -> None:
        self._statistics = Statistics()

    def freeze(self) -> None:
        self._statistics.freeze()

    def reset(self) -> None:
        self._statistics.reset()

    def __call__(self, source: Observable[Sized]) -> Observable[Sized]:
        self.reset()

        def on_next(observer: abc.ObserverBase[Sized], item: Sized) -> None:
            self._statistics.submit(len(item))
            observer.on_next(item)

        def on_completed(observer: abc.ObserverBase[Sized]) -> None:
            self._statistics.freeze()
            observer.on_completed()

        return pipe_operator(source, on_next, on_completed=on_completed)


bind_properties(SizedStatistics, '_statistics', readonly=('count', 'rate', 'elapsed'))
