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
from ..models import BACK_POINTER_SIZE, AudioTag, FlvHeader, FlvTag, ScriptTag, VideoTag
from .correct import correct
from .typing import FLVStream, FLVStreamItem

__all__ = ('Limiter',)


class Limiter:
    def __init__(self, filesize_limit: int = 0, duration_limit: int = 0) -> None:
        self.filesize_limit = filesize_limit
        self.duration_limit = duration_limit
        self._reset()

    def _reset(self) -> None:
        self._filesize: int = 0
        self._duration: float = 0.0
        self._max_size_between_keyframes: int = 0
        self._max_duration_between_keyframes: float = 0.0
        self._first_keyframe_tag: Optional[VideoTag] = None
        self._last_keyframe_tag: Optional[VideoTag] = None
        self._last_flv_header: Optional[FlvHeader] = None
        self._last_metadata_tag: Optional[ScriptTag] = None
        self._last_audio_sequence_header: Optional[AudioTag] = None
        self._last_video_sequence_header: Optional[VideoTag] = None

    def __call__(self, source: FLVStream) -> FLVStream:
        def on_next(observer: abc.ObserverBase[FLVStreamItem], item: FLVStreamItem) -> None:
            if isinstance(item, FlvHeader):
                self._reset()
                self._filesize += item.size + BACK_POINTER_SIZE
                self._last_flv_header = item
            else:
                if is_metadata_tag(item):
                    self._last_metadata_tag = item
                elif is_audio_sequence_header(item):
                    self._last_audio_sequence_header = item
                elif is_video_sequence_header(item):
                    self._last_video_sequence_header = item
                if self._check_limits(item):
                    self._insert_header_and_tags(observer)
            observer.on_next(item)

        return pipe_operator(source, on_next, on_subscribe=self._reset, on_dispose=self._reset).pipe(correct())

    def _insert_header_and_tags(self, observer: abc.ObserverBase[FLVStreamItem]) -> None:
        assert self._last_flv_header is not None
        observer.on_next(self._last_flv_header)
        self._filesize = self._last_flv_header.size
        for tag in (self._last_metadata_tag, self._last_video_sequence_header, self._last_audio_sequence_header):
            if tag is not None:
                observer.on_next(tag)
                self._filesize += tag.tag_size
        self._duration = 0.0
        self._first_keyframe_tag = self._last_keyframe_tag

    def _check_limits(self, tag: FlvTag) -> bool:
        self._filesize += tag.tag_size + BACK_POINTER_SIZE
        if not is_video_nalu_keyframe(tag):
            return False
        if self._first_keyframe_tag is None:
            self._first_keyframe_tag = tag
        if self._last_keyframe_tag is not None:
            self._max_size_between_keyframes = max(
                self._max_size_between_keyframes, tag.offset - self._last_keyframe_tag.offset
            )
            self._max_duration_between_keyframes = max(
                self._max_duration_between_keyframes, (tag.timestamp - self._last_keyframe_tag.timestamp) / 1000
            )
        self._last_keyframe_tag = tag
        self._duration = (self._last_keyframe_tag.timestamp - self._first_keyframe_tag.timestamp) / 1000

        if self.filesize_limit > 0 and self._filesize + self._max_size_between_keyframes >= self.filesize_limit:
            logger.debug(f'File size will be over the limit: {self._filesize} + {self._max_size_between_keyframes}')
            return True
        if self.duration_limit > 0 and self._duration + self._max_duration_between_keyframes >= self.duration_limit:
            logger.debug(f'Duration will be over the limit: {self._duration} + {self._max_duration_between_keyframes}')
            return True
        return False
