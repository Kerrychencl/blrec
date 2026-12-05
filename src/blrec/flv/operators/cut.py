from __future__ import annotations

from typing import Optional

from loguru import logger
from reactivex import abc

from blrec.utils.operators import pipe_operator

from ..common import (
    is_audio_sequence_header,
    is_metadata_tag,
    is_video_nalu_keyframe,
    is_video_sequence_header,
)
from ..models import AudioTag, FlvHeader, FlvTag, ScriptTag, VideoTag
from ..utils import format_timestamp
from .correct import correct
from .typing import FLVStream, FLVStreamItem

__all__ = ('Cutter',)


class Cutter:
    def __init__(self, min_duration: int = 5_000) -> None:
        self._min_duration = min_duration
        self._reset()

    def _reset(self) -> None:
        self._cutting = self._triggered = False
        self._last_timestamp: int = 0
        self._last_flv_header: Optional[FlvHeader] = None
        self._last_metadata_tag: Optional[ScriptTag] = None
        self._last_audio_sequence_header: Optional[AudioTag] = None
        self._last_video_sequence_header: Optional[VideoTag] = None

    def is_cutting(self) -> bool:
        return self._cutting

    def can_cut_stream(self) -> bool:
        return not (self._triggered or self._cutting) and self._last_timestamp >= self._min_duration

    def cut_stream(self) -> bool:
        if self.can_cut_stream():
            self._triggered = True
            return True
        return False

    def __call__(self, source: FLVStream) -> FLVStream:
        def on_next(observer: abc.ObserverBase[FLVStreamItem], item: FLVStreamItem) -> None:
            if isinstance(item, FlvHeader):
                self._reset()
                self._last_flv_header = item
            else:
                if is_metadata_tag(item):
                    self._last_metadata_tag = item
                elif is_audio_sequence_header(item):
                    self._last_audio_sequence_header = item
                elif is_video_sequence_header(item):
                    self._last_video_sequence_header = item
                self._last_timestamp = item.timestamp
                if self._triggered and is_video_nalu_keyframe(item):
                    self._cutting = True
                    logger.info(f'Cut stream at {format_timestamp(item.timestamp)}')
                if self._cutting:
                    assert self._last_flv_header is not None
                    for tag in (
                        self._last_flv_header,
                        self._last_metadata_tag,
                        self._last_video_sequence_header,
                        self._last_audio_sequence_header,
                    ):
                        if tag is not None:
                            observer.on_next(tag)
                    self._cutting = self._triggered = False
            observer.on_next(item)

        return pipe_operator(source, on_next, on_subscribe=self._reset, on_dispose=self._reset).pipe(correct())
