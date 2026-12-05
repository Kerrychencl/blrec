from __future__ import annotations

from typing import Union

from loguru import logger
from reactivex import Observable, abc

from blrec.utils.operators import pipe_operator

from .playlist_dumper import PlaylistDumper
from .segment_dumper import SegmentDumper
from .segment_fetcher import InitSectionData, SegmentData

__all__ = ('Limiter',)


class Limiter:
    def __init__(
        self,
        playlist_dumper: PlaylistDumper,
        segment_dumper: SegmentDumper,
        *,
        filesize_limit: int = 0,
        duration_limit: int = 0,
    ) -> None:
        self._playlist_dumper = playlist_dumper
        self._segment_dumper = segment_dumper
        self.filesize_limit = filesize_limit
        self.duration_limit = duration_limit

    def _will_over_limits(self, item: Union[InitSectionData, SegmentData]) -> bool:
        if self.filesize_limit > 0 and self._segment_dumper.filesize + len(item) >= self.filesize_limit:
            logger.debug(f'File size will be over the limit: {self._segment_dumper.filesize} + {len(item)}')
            return True
        if self.duration_limit > 0 and self._playlist_dumper.duration + float(item.segment.duration) >= self.duration_limit:
            logger.debug(f'Duration will be over the limit: {self._playlist_dumper.duration} + {item.segment.duration}')
            return True
        return False

    def __call__(
        self, source: Observable[Union[InitSectionData, SegmentData]]
    ) -> Observable[Union[InitSectionData, SegmentData]]:
        def on_next(
            observer: abc.ObserverBase[Union[InitSectionData, SegmentData]],
            item: Union[InitSectionData, SegmentData],
        ) -> None:
            if self._will_over_limits(item):
                item.segment.custom_parser_values['split'] = True
            observer.on_next(item)

        return pipe_operator(source, on_next)
