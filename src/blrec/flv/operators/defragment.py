from typing import Callable, List

from loguru import logger
from reactivex import abc

from blrec.utils.operators import pipe_operator

from ..models import FlvHeader
from .typing import FLVStream, FLVStreamItem

__all__ = ('defragment',)


def defragment(min_tags: int = 10) -> Callable[[FLVStream], FLVStream]:
    def _defragment(source: FLVStream) -> FLVStream:
        gathering = False
        gathered: List[FLVStreamItem] = []

        def reset() -> None:
            nonlocal gathering
            gathering = False
            gathered.clear()

        def on_next(observer: abc.ObserverBase[FLVStreamItem], item: FLVStreamItem) -> None:
            nonlocal gathering
            if isinstance(item, FlvHeader):
                if gathered:
                    logger.debug(f'Discarded {len(gathered)} items, total size: {sum(len(t) for t in gathered)}')
                    gathered.clear()
                gathering = True
                logger.debug('Gathering items...')
            if gathering:
                gathered.append(item)
                if len(gathered) > min_tags:
                    for it in gathered:
                        observer.on_next(it)
                    gathered.clear()
                    gathering = False
                    logger.debug('Not a fragmented stream, stopped the gathering')
            else:
                observer.on_next(item)

        return pipe_operator(source, on_next, on_subscribe=reset, on_dispose=reset)

    return _defragment
