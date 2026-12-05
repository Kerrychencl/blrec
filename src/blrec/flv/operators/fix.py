import math
from typing import Callable, Optional

from loguru import logger
from reactivex import abc

from blrec.utils.operators import pipe_operator

from ..common import is_audio_tag, is_metadata_tag, is_script_tag, is_video_tag, parse_metadata
from ..models import AudioTag, FlvHeader, FlvTag, ScriptTag, VideoTag
from .typing import FLVStream, FLVStreamItem

__all__ = ('fix',)


def fix() -> Callable[[FLVStream], FLVStream]:
    def _fix(source: FLVStream) -> FLVStream:
        delta = 0
        last_tag: Optional[FlvTag] = None
        last_audio_tag: Optional[AudioTag] = None
        last_video_tag: Optional[VideoTag] = None
        frame_rate = 30.0
        video_interval = math.ceil(1000 / frame_rate)
        sound_interval = math.ceil(1000 / 44)

        def reset() -> None:
            nonlocal delta, last_tag, last_audio_tag, last_video_tag, frame_rate, video_interval, sound_interval
            delta = 0
            last_tag = last_audio_tag = last_video_tag = None
            frame_rate = 30.0
            video_interval = math.ceil(1000 / frame_rate)
            sound_interval = math.ceil(1000 / 44)

        def update_parameters(tag: ScriptTag) -> None:
            nonlocal frame_rate, video_interval
            md = parse_metadata(tag)
            if fps := (md.get('fps') or md.get('framerate')):
                frame_rate = fps
                video_interval = math.ceil(1000 / frame_rate)
                logger.debug(f'frame rate: {frame_rate}, video frame interval: {video_interval}')

        def update_delta(tag: FlvTag) -> None:
            nonlocal delta
            if is_video_tag(tag) and last_video_tag is not None:
                delta = last_video_tag.timestamp - tag.timestamp + video_interval
            elif is_audio_tag(tag) and last_audio_tag is not None:
                delta = last_audio_tag.timestamp - tag.timestamp + sound_interval
            if last_tag is not None and tag.timestamp + delta <= last_tag.timestamp:
                if is_video_tag(tag):
                    delta = last_tag.timestamp - tag.timestamp + video_interval
                elif is_audio_tag(tag):
                    delta = last_tag.timestamp - tag.timestamp + sound_interval

        def is_ts_rebounded(tag: FlvTag) -> bool:
            if is_audio_tag(tag) and last_audio_tag is not None:
                return (tag.timestamp + delta < last_audio_tag.timestamp) if last_audio_tag.is_aac_header() else (tag.timestamp + delta <= last_audio_tag.timestamp)
            if is_video_tag(tag) and last_video_tag is not None:
                return (tag.timestamp + delta < last_video_tag.timestamp) if last_video_tag.is_avc_header() else (tag.timestamp + delta <= last_video_tag.timestamp)
            return False

        def is_ts_incontinuous(tag: FlvTag) -> bool:
            return last_tag is not None and (tag.timestamp + delta - last_tag.timestamp > max(sound_interval, video_interval) + 1)

        def on_next(observer: abc.ObserverBase[FLVStreamItem], item: FLVStreamItem) -> None:
            nonlocal last_tag, last_audio_tag, last_video_tag
            if isinstance(item, FlvHeader):
                reset()
                observer.on_next(item)
                return
            tag = item
            if is_script_tag(tag):
                if is_metadata_tag(tag):
                    update_parameters(tag)
                observer.on_next(tag)
                return

            reason = 'rebounded' if is_ts_rebounded(tag) else ('incontinuous' if is_ts_incontinuous(tag) else '')
            if reason:
                update_delta(tag)
                logger.warning(
                    f'Timestamp {reason}, updated delta: {delta}\n'
                    f'last tag: {last_tag}\nlast video tag: {last_video_tag}\n'
                    f'last audio tag: {last_audio_tag}\ncurrent tag: {tag}'
                )
            if delta != 0:
                tag = tag.evolve(timestamp=tag.timestamp + delta)
            last_tag = tag
            if is_audio_tag(tag):
                last_audio_tag = tag
            elif is_video_tag(tag):
                last_video_tag = tag
            observer.on_next(tag)

        return pipe_operator(source, on_next, on_subscribe=reset, on_dispose=reset)

    return _fix
