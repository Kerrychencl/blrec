from typing import Callable, List

from loguru import logger
from reactivex import abc

from blrec.utils.operators import pipe_operator

from ..common import (
    find_aac_header_tag,
    find_avc_header_tag,
    find_metadata_tag,
    is_audio_tag,
    is_avc_end_sequence,
    is_script_tag,
    is_video_nalu_keyframe,
    is_video_tag,
)
from ..models import AudioTag, FlvHeader, FlvTag, ScriptTag, VideoTag
from .typing import FLVStream, FLVStreamItem

__all__ = ('sort',)


def sort() -> Callable[[FLVStream], FLVStream]:
    "Sort tags in GOP by timestamp to ensure subsequent operators work as expected."

    def _sort(source: FLVStream) -> FLVStream:
        gop_tags: List[FlvTag] = []

        def push_gop_tags(observer: abc.ObserverBase[FLVStreamItem]) -> None:
            if not gop_tags:
                return
            logger.opt(lazy=True).trace(
                'Tags in GOP:\nNumber of tags: {}\nTotal size of tags: {}\nThe first tag is {}\nThe last tag is {}',
                lambda: len(gop_tags), lambda: sum(map(len, gop_tags)), lambda: gop_tags[0], lambda: gop_tags[-1],
            )
            if len(gop_tags) < 10:
                avc_hdr, aac_hdr = find_avc_header_tag(gop_tags), find_aac_header_tag(gop_tags)
                if avc_hdr is not None and aac_hdr is not None:
                    if (md := find_metadata_tag(gop_tags)) is not None:
                        observer.on_next(md)
                    observer.on_next(avc_hdr)
                    observer.on_next(aac_hdr)
                    gop_tags.clear()
                    return

            script_tags: List[ScriptTag] = []
            video_tags: List[VideoTag] = []
            audio_tags: List[AudioTag] = []
            for tag in gop_tags:
                if is_video_tag(tag):
                    video_tags.append(tag)
                elif is_audio_tag(tag):
                    audio_tags.append(tag)
                elif is_script_tag(tag):
                    script_tags.append(tag)

            sorted_tags: List[FlvTag] = []
            i = len(audio_tags) - 1
            for vtag in reversed(video_tags):
                sorted_tags.insert(0, vtag)
                while i >= 0 and audio_tags[i].timestamp >= vtag.timestamp:
                    sorted_tags.insert(1, audio_tags[i])
                    i -= 1

            for tag in (*script_tags, *sorted_tags):
                observer.on_next(tag)
            gop_tags.clear()

        def on_next(observer: abc.ObserverBase[FLVStreamItem], item: FLVStreamItem) -> None:
            if isinstance(item, FlvHeader) or is_avc_end_sequence(item):
                push_gop_tags(observer)
                observer.on_next(item)
                return
            if is_video_nalu_keyframe(item):
                push_gop_tags(observer)
            gop_tags.append(item)

        def on_completed(observer: abc.ObserverBase[FLVStreamItem]) -> None:
            push_gop_tags(observer)
            observer.on_completed()

        def on_error(observer: abc.ObserverBase[FLVStreamItem], exc: Exception) -> None:
            push_gop_tags(observer)
            observer.on_error(exc)

        def dispose() -> None:
            if gop_tags:
                logger.debug(
                    f'Remaining tags:\nNumber of tags: {len(gop_tags)}\n'
                    f'Total size of tags: {sum(map(len, gop_tags))}\n'
                    f'The first tag is {gop_tags[0]}\nThe last tag is {gop_tags[-1]}'
                )
            gop_tags.clear()

        return pipe_operator(
            source, on_next, on_error=on_error, on_completed=on_completed, on_subscribe=gop_tags.clear, on_dispose=dispose
        )

    return _sort
