from __future__ import annotations

import io
from typing import Any

from reactivex import Observable, Subject, abc

from blrec.utils.mixins import bind_properties
from blrec.utils.operators import pipe_operator

from ..statistics import Statistics

__all__ = ('StreamStatistics',)


class StreamStatistics:
    def __init__(self) -> None:
        self._statistics = Statistics()

    def freeze(self) -> None:
        self._statistics.freeze()

    def reset(self) -> None:
        self._statistics.reset()

    def __call__(self, source: Observable[io.RawIOBase]) -> Observable[io.RawIOBase]:
        self.reset()

        def on_next(observer: abc.ObserverBase[io.RawIOBase], stream: io.RawIOBase) -> None:
            calculable = CalculableStream(stream)
            calculable.size_updates.subscribe(self._statistics.submit)
            observer.on_next(calculable)

        def on_completed(observer: abc.ObserverBase[io.RawIOBase]) -> None:
            self._statistics.freeze()
            observer.on_completed()

        return pipe_operator(source, on_next, on_completed=on_completed)


bind_properties(StreamStatistics, '_statistics', readonly=('count', 'rate', 'elapsed'))


class CalculableStream(io.RawIOBase):
    def __init__(self, stream: io.RawIOBase) -> None:
        self._stream = stream
        self._offset: int = 0
        self._size_updates: Subject[int] = Subject()

    @property
    def size_updates(self) -> Observable[int]:
        return self._size_updates

    def read(self, size: int = -1) -> bytes:
        data = self._stream.read(size)
        assert data is not None
        self._offset += len(data)
        self._size_updates.on_next(len(data))
        return data

    def readinto(self, b: Any) -> int:
        n = self._stream.readinto(b)
        assert n is not None
        self._offset += n
        self._size_updates.on_next(n)
        return n

    def tell(self) -> int:
        return self._offset
