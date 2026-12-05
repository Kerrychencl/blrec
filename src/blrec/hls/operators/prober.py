from __future__ import annotations

import io
from typing import List, Union

from loguru import logger
from reactivex import Observable, Subject, abc

from blrec.utils.ffprobe import StreamProfile, ffprobe_on
from blrec.utils.operators import pipe_operator

from .segment_fetcher import InitSectionData, SegmentData

__all__ = ('Prober', 'StreamProfile')


class Prober:
    def __init__(self) -> None:
        self._profiles: Subject[StreamProfile] = Subject()

    def _reset(self) -> None:
        self._gathering: bool = False
        self._gathered_items: List[Union[InitSectionData, SegmentData]] = []

    @property
    def profiles(self) -> Observable[StreamProfile]:
        return self._profiles

    def __call__(
        self, source: Observable[Union[InitSectionData, SegmentData]]
    ) -> Observable[Union[InitSectionData, SegmentData]]:
        def on_next(
            observer: abc.ObserverBase[Union[InitSectionData, SegmentData]],
            item: Union[InitSectionData, SegmentData],
        ) -> None:
            if isinstance(item, InitSectionData):
                self._gathered_items.clear()
                self._gathering = True
            if self._gathering:
                self._gathered_items.append(item)
                if len(self._gathered_items) >= 10:
                    try:
                        self._do_probe()
                    except Exception as e:
                        logger.warning(f'Failed to probe stream: {repr(e)}')
                    finally:
                        self._gathered_items.clear()
                        self._gathering = False
            observer.on_next(item)

        return pipe_operator(source, on_next, on_subscribe=self._reset, on_dispose=self._reset)

    def _do_probe(self) -> None:
        bytes_io = io.BytesIO()
        for item in self._gathered_items:
            bytes_io.write(item.payload)
        ffprobe_on(bytes_io.getvalue()).subscribe(
            self._profiles.on_next,
            lambda e: logger.warning(f'Failed to probe stream by ffprobe: {repr(e)}'),
        )
