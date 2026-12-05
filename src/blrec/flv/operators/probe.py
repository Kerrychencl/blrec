from __future__ import annotations

import io
from typing import List, cast

from loguru import logger
from reactivex import Observable, Subject, abc

from blrec.utils.operators import pipe_operator

from ...utils.ffprobe import StreamProfile, ffprobe_on
from ..common import find_aac_header_tag, find_avc_header_tag
from ..io import FlvWriter
from ..models import FlvHeader, FlvTag
from .typing import FLVStream, FLVStreamItem

__all__ = ('Prober', 'StreamProfile')


class Prober:
    def __init__(self) -> None:
        self._profiles: Subject[StreamProfile] = Subject()

    def _reset(self) -> None:
        self._gathering: bool = False
        self._gathered_items: List[FLVStreamItem] = []

    @property
    def profiles(self) -> Observable[StreamProfile]:
        return self._profiles

    def __call__(self, source: FLVStream) -> FLVStream:
        def on_next(observer: abc.ObserverBase[FLVStreamItem], item: FLVStreamItem) -> None:
            if isinstance(item, FlvHeader):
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
        writer = FlvWriter(bytes_io)
        writer.write_header(cast(FlvHeader, self._gathered_items[0]))
        tags = cast(List[FlvTag], self._gathered_items[1:])
        avc_hdr, aac_hdr = find_avc_header_tag(tags), find_aac_header_tag(tags)
        if avc_hdr is not None and aac_hdr is not None:
            i_avc, i_aac = tags.index(avc_hdr), tags.index(aac_hdr)
            if i_avc > i_aac:
                tags[i_aac], tags[i_avc] = avc_hdr, aac_hdr
        for tag in tags:
            writer.write_tag(tag)
        ffprobe_on(bytes_io.getvalue()).subscribe(
            self._profiles.on_next,
            lambda e: logger.warning(f'Failed to probe stream by ffprobe: {repr(e)}'),
        )
