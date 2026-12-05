from typing import Callable, Optional

from loguru import logger
from reactivex import abc

from blrec.utils.operators import pipe_operator

from ..common import is_script_tag, is_sequence_header
from ..models import FlvHeader, FlvTag
from .typing import FLVStream, FLVStreamItem

__all__ = ('correct',)


def correct() -> Callable[[FLVStream], FLVStream]:
    def _correct(source: FLVStream) -> FLVStream:
        delta: Optional[int] = None
        first_data_tag: Optional[FlvTag] = None

        def reset() -> None:
            nonlocal delta, first_data_tag
            delta = first_data_tag = None

        def shift(tag: FlvTag, d: int) -> FlvTag:
            return tag if d == 0 else tag.evolve(timestamp=tag.timestamp + d)

        def on_next(observer: abc.ObserverBase[FLVStreamItem], item: FLVStreamItem) -> None:
            nonlocal delta, first_data_tag
            if isinstance(item, FlvHeader):
                reset()
                observer.on_next(item)
                return
            tag = item
            if is_script_tag(tag):
                observer.on_next(shift(tag, -tag.timestamp))
                return
            if delta is None:
                if is_sequence_header(tag):
                    observer.on_next(shift(tag, -tag.timestamp))
                elif first_data_tag is None:
                    first_data_tag = tag
                    logger.debug(f'The first data tag: {first_data_tag}')
                else:
                    logger.debug(f'The second data tag: {tag}')
                    ordered = (first_data_tag, tag) if tag.timestamp >= first_data_tag.timestamp else (tag, first_data_tag)
                    delta = -ordered[0].timestamp
                    logger.debug(f'Timestamp delta: {delta}')
                    observer.on_next(shift(ordered[0], delta))
                    observer.on_next(shift(ordered[1], delta))
                    first_data_tag = None
                return
            observer.on_next(shift(tag, delta))

        return pipe_operator(source, on_next, on_subscribe=reset, on_dispose=reset)

    return _correct
