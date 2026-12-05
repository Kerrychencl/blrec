from __future__ import annotations

from enum import IntEnum, auto
from typing import Callable, List, Optional, TypedDict, cast

import attr
from loguru import logger
from reactivex import Observable, Subject, abc
from typing_extensions import TypeGuard

from blrec.utils.operators import pipe_operator

from ...utils.hash import cksum
from ..common import (
    create_script_tag,
    is_audio_sequence_header,
    is_metadata_tag,
    is_script_tag,
    is_sequence_header,
    is_video_sequence_header,
    parse_scriptdata,
)
from ..models import AudioTag, FlvHeader, FlvTag, ScriptTag, VideoTag
from ..scriptdata import ScriptData
from ..utils import format_timestamp
from .typing import FLVStream, FLVStreamItem

__all__ = ('concat', 'JoinPointExtractor', 'JoinPoint', 'JoinPointData')


@attr.s(auto_attribs=True, slots=True, frozen=True)
class JoinPoint:
    seamless: bool
    timestamp: float
    crc32: str

    @classmethod
    def from_metadata_value(cls, value: JoinPointData) -> JoinPoint:
        return cls(timestamp=int(value['timestamp']), seamless=value['seamless'], crc32=value['crc32'])

    def to_metadata_value(self) -> JoinPointData:
        return dict(timestamp=float(self.timestamp), seamless=self.seamless, crc32=self.crc32)

    def __str__(self) -> str:
        return f"seamless: {'yes' if self.seamless else 'no'}, timestamp: {format_timestamp(int(self.timestamp))}, crc32: {self.crc32}"


class JoinPointData(TypedDict):
    seamless: bool
    timestamp: float
    crc32: str


class ACTION(IntEnum):
    NOOP = auto()
    CORRECT = auto()
    GATHER = auto()
    CANCEL = auto()
    CONCAT = auto()
    CONCAT_AND_GATHER = auto()


def concat(num_of_last_tags: int = 3, max_duration: int = 20_000) -> Callable[[FLVStream], FLVStream]:
    def _concat(source: FLVStream) -> FLVStream:
        delta = 0
        action = ACTION.NOOP
        last_tags: List[FlvTag] = []
        gathered_tags: List[FlvTag] = []
        last_flv_header: Optional[FlvHeader] = None
        last_audio_hdr: Optional[AudioTag] = None
        last_video_hdr: Optional[VideoTag] = None

        def reset() -> None:
            nonlocal delta, action, last_tags, gathered_tags, last_flv_header, last_audio_hdr, last_video_hdr
            delta, action = 0, ACTION.NOOP
            last_tags, gathered_tags = [], []
            last_flv_header = last_audio_hdr = last_video_hdr = None

        def update_last_tags(tag: FlvTag) -> None:
            nonlocal last_audio_hdr, last_video_hdr
            last_tags.append(tag)
            if len(last_tags) > num_of_last_tags:
                last_tags.pop(0)
            if is_audio_sequence_header(tag):
                last_audio_hdr = tag
            elif is_video_sequence_header(tag):
                last_video_hdr = tag

        def _check_seq_header(tag: FlvTag, prev: Optional[FlvTag], kind: str) -> None:
            nonlocal action
            if prev is None:
                logger.debug(f'Cancel concat due to no last {kind} sequence header')
                action = ACTION.CANCEL
            elif not tag.is_the_same_as(prev):
                logger.debug(f'Cancel concat due to {kind} sequence header changed')
                action = ACTION.CANCEL

        def gather_tags(tag: FlvTag) -> None:
            nonlocal last_audio_hdr, last_video_hdr
            if is_audio_sequence_header(tag):
                _check_seq_header(tag, last_audio_hdr, 'audio')
                last_audio_hdr = tag
            elif is_video_sequence_header(tag):
                _check_seq_header(tag, last_video_hdr, 'video')
                last_video_hdr = tag
            gathered_tags.append(tag)

        def find_last_duplicated_tag(tags: List[FlvTag]) -> int:
            logger.debug('Finding duplicated tags...')
            last_out = last_tags[-1]
            logger.debug(f'The last output tag is {last_out}')
            for idx, tag in enumerate(tags):
                if tag.is_the_same_as(last_out) and all(
                    a.is_the_same_as(b)
                    for a, b in zip(tags[max(0, idx - (len(last_tags) - 1)) : idx], last_tags[:-1])
                ):
                    logger.debug(f'The last duplicated tag found at {idx} is {tag}')
                    return idx
            logger.debug('No duplicated tag found')
            return -1

        def correct_ts(tag: FlvTag) -> FlvTag:
            return tag if delta == 0 else tag.evolve(timestamp=tag.timestamp + delta)

        def do_concat(observer: abc.ObserverBase[FLVStreamItem]) -> None:
            nonlocal delta
            logger.debug(
                f'Concatenating... gathered {len(gathered_tags)} tags, total size: {sum(t.tag_size for t in gathered_tags)}'
            )
            tags = [t for t in gathered_tags if not is_metadata_tag(t) and not is_sequence_header(t)]
            logger.debug(f'{len(tags)} data tags, total size: {sum(t.tag_size for t in tags)}')
            if not tags:
                return
            if (index := find_last_duplicated_tag(tags)) >= 0:
                seamless = True
                delta = last_tags[-1].timestamp - tags[index].timestamp
                tags = tags[index + 1 :]
            else:
                seamless = False
                delta = last_tags[-1].timestamp - tags[0].timestamp + 10
            logger.debug(f'Updated delta: {delta}, seamless: {seamless}')
            if tags:
                next_tag = correct_ts(tags[0])
                assert next_tag.body
                jp = JoinPoint(seamless=seamless, timestamp=float(next_tag.timestamp), crc32=cksum(next_tag.body))
                logger.debug(f'join point: {jp}; next tag: {next_tag}')
                observer.on_next(create_script_tag(ScriptData(name='onJoinPoint', value=attr.asdict(jp))))
            for tag in tags:
                tag = correct_ts(tag)
                update_last_tags(tag)
                observer.on_next(tag)
            gathered_tags.clear()

        def do_cancel(observer: abc.ObserverBase[FLVStreamItem]) -> None:
            logger.debug(
                f'Cancelling... gathered {len(gathered_tags)} tags, total size: {sum(t.tag_size for t in gathered_tags)}'
            )
            assert last_flv_header is not None
            observer.on_next(last_flv_header)
            for tag in gathered_tags:
                update_last_tags(tag)
                observer.on_next(tag)
            gathered_tags.clear()

        def on_next(observer: abc.ObserverBase[FLVStreamItem], item: FLVStreamItem) -> None:
            nonlocal action, last_flv_header
            if isinstance(item, FlvHeader):
                if last_flv_header is None:
                    logger.debug('No operation needed for the first stream')
                    last_flv_header, action = item, ACTION.NOOP
                    observer.on_next(item)
                else:
                    logger.debug('Gathering tags for deduplication...')
                    last_flv_header = item
                    action = ACTION.CONCAT_AND_GATHER if action == ACTION.GATHER else ACTION.GATHER
                return

            tag = item
            while True:
                if action in (ACTION.NOOP, ACTION.CORRECT):
                    if action == ACTION.CORRECT:
                        tag = correct_ts(tag)
                    update_last_tags(tag)
                    observer.on_next(tag)
                    return
                if action in (ACTION.CONCAT, ACTION.CONCAT_AND_GATHER):
                    do_concat(observer)
                    if action == ACTION.CONCAT_AND_GATHER:
                        action = ACTION.GATHER
                    else:
                        action = ACTION.CORRECT
                        return
                if action == ACTION.GATHER:
                    gather_tags(tag)
                    if action == ACTION.CANCEL:
                        do_cancel(observer)
                        action = ACTION.NOOP
                        return
                    if gathered_tags[-1].timestamp >= max_duration:
                        action = ACTION.CONCAT
                        continue
                break

        def on_completed(observer: abc.ObserverBase[FLVStreamItem]) -> None:
            if action == ACTION.GATHER:
                do_concat(observer)
            observer.on_completed()

        def on_error(observer: abc.ObserverBase[FLVStreamItem], e: Exception) -> None:
            if action == ACTION.GATHER:
                do_concat(observer)
            observer.on_error(e)

        return pipe_operator(
            source, on_next, on_error=on_error, on_completed=on_completed, on_subscribe=reset, on_dispose=reset
        )

    return _concat


class JoinPointExtractor:
    def __init__(self) -> None:
        self._join_points: Subject[List[JoinPoint]] = Subject()

    @property
    def join_points(self) -> Observable[List[JoinPoint]]:
        return self._join_points

    def __call__(self, source: FLVStream) -> FLVStream:
        stream_index = -1
        join_points: List[JoinPoint] = []
        join_point_tag: Optional[ScriptTag] = None

        def reset() -> None:
            nonlocal stream_index, join_points, join_point_tag
            stream_index, join_points, join_point_tag = -1, [], None

        def push() -> None:
            self._join_points.on_next(join_points.copy())

        def on_next(observer: abc.ObserverBase[FLVStreamItem], item: FLVStreamItem) -> None:
            nonlocal stream_index, join_point_tag
            if isinstance(item, FlvHeader):
                stream_index += 1
                if stream_index > 0:
                    push()
                    join_points.clear()
                join_point_tag = None
                observer.on_next(item)
                return
            if join_point_tag:
                join_points.append(self._make_join_point(join_point_tag, item))
                join_point_tag = None
            if self._is_join_point_tag(item):
                join_point_tag = item
                return
            observer.on_next(item)

        def on_completed(observer: abc.ObserverBase[FLVStreamItem]) -> None:
            push()
            observer.on_completed()

        def on_error(observer: abc.ObserverBase[FLVStreamItem], e: Exception) -> None:
            push()
            observer.on_error(e)

        def dispose() -> None:
            push()
            reset()

        return pipe_operator(
            source, on_next, on_error=on_error, on_completed=on_completed, on_subscribe=reset, on_dispose=dispose
        )

    def _is_join_point_tag(self, tag: FlvTag) -> TypeGuard[ScriptTag]:
        return is_script_tag(tag) and parse_scriptdata(tag)['name'] == 'onJoinPoint'

    def _make_join_point(self, join_point_tag: ScriptTag, next_tag: FlvTag) -> JoinPoint:
        jp_data = cast(JoinPointData, parse_scriptdata(join_point_tag)['value'])
        assert next_tag.body, next_tag
        jp = JoinPoint(seamless=jp_data['seamless'], timestamp=next_tag.timestamp, crc32=jp_data['crc32'])
        logger.debug(f'Extracted join point: {jp}; next tag: {next_tag}')
        if cksum(next_tag.body) != jp_data['crc32']:
            logger.warning(
                f'Timestamp of extracted join point may be incorrect\n'
                f'join point data: {jp_data}\njoin point tag: {join_point_tag}\nnext tag: {next_tag}\n'
            )
        return jp
