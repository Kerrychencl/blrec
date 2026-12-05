from __future__ import annotations

from typing import Union

from reactivex import Observable, abc

from blrec.utils.operators import pipe_operator

from .playlist_dumper import PlaylistDumper
from .segment_fetcher import InitSectionData, SegmentData

__all__ = ('Cutter',)


class Cutter:
    def __init__(self, playlist_dumper: PlaylistDumper, min_duration: float = 5.0) -> None:
        self._playlist_dumper = playlist_dumper
        self._min_duration = min_duration
        self._reset()
        self._playlist_dumper.file_opened.subscribe(lambda _: setattr(self, '_cutting', False))

    def _reset(self) -> None:
        self._cutting = False
        self._triggered = False

    def is_cutting(self) -> bool:
        return self._cutting

    def can_cut_stream(self) -> bool:
        return not (self._triggered or self._cutting) and self._playlist_dumper.duration >= self._min_duration

    def cut_stream(self) -> bool:
        if self.can_cut_stream():
            self._triggered = True
            return True
        return False

    def __call__(
        self, source: Observable[Union[InitSectionData, SegmentData]]
    ) -> Observable[Union[InitSectionData, SegmentData]]:
        def on_next(
            observer: abc.ObserverBase[Union[InitSectionData, SegmentData]],
            item: Union[InitSectionData, SegmentData],
        ) -> None:
            if self._triggered:
                item.segment.custom_parser_values['split'] = True
                self._cutting = True
                self._triggered = False
            observer.on_next(item)

        return pipe_operator(source, on_next, on_subscribe=self._reset)
