from typing import Callable, Optional

from loguru import logger
from reactivex import abc

from blrec.utils.operators import pipe_operator

from ..common import is_audio_sequence_header, is_metadata_tag, is_video_sequence_header, parse_metadata
from ..models import AudioTag, FlvHeader, ScriptTag, VideoTag
from .typing import FLVStream, FLVStreamItem

__all__ = ('split',)


def split() -> Callable[[FLVStream], FLVStream]:
    def _split(source: FLVStream) -> FLVStream:
        changed = False
        last_flv_header: Optional[FlvHeader] = None
        last_metadata_tag: Optional[ScriptTag] = None
        last_audio_hdr: Optional[AudioTag] = None
        last_video_hdr: Optional[VideoTag] = None

        def reset() -> None:
            nonlocal changed, last_flv_header, last_metadata_tag, last_audio_hdr, last_video_hdr
            changed = False
            last_flv_header = last_metadata_tag = last_audio_hdr = last_video_hdr = None

        def on_next(observer: abc.ObserverBase[FLVStreamItem], item: FLVStreamItem) -> None:
            nonlocal changed, last_flv_header, last_metadata_tag, last_audio_hdr, last_video_hdr
            if isinstance(item, FlvHeader):
                reset()
                last_flv_header = item
                observer.on_next(item)
                return

            tag = item
            if is_metadata_tag(tag):
                logger.debug(f'Metadata tag: {tag}, metadata: {parse_metadata(tag)}')
                had_prev = last_metadata_tag is not None
                last_metadata_tag = tag
                if had_prev:
                    return
            elif is_audio_sequence_header(tag):
                logger.debug(f'Audio sequence header: {tag}')
                prev = last_audio_hdr
                last_audio_hdr = tag
                if prev is not None:
                    if not tag.is_the_same_as(prev):
                        logger.warning('Audio parameters changed')
                        changed = True
                    return
            elif is_video_sequence_header(tag):
                logger.debug(f'Video sequence header: {tag}')
                prev = last_video_hdr
                last_video_hdr = tag
                if prev is not None:
                    if not tag.is_the_same_as(prev):
                        logger.warning('Video parameters changed')
                        changed = True
                    return
            elif changed:
                logger.debug('Splitting stream...')
                changed = False
                assert last_flv_header is not None
                for h in (last_flv_header, last_metadata_tag, last_video_hdr, last_audio_hdr):
                    if h is not None:
                        observer.on_next(h)
                logger.debug('Splitted stream')

            observer.on_next(tag)

        return pipe_operator(source, on_next, on_subscribe=reset, on_dispose=reset)

    return _split
