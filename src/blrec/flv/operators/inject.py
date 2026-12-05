from __future__ import annotations

from typing import Any, Callable, Dict, cast

from loguru import logger
from reactivex import abc

from blrec.utils.operators import pipe_operator

from ..common import create_metadata_tag, enrich_metadata, is_metadata_tag, parse_metadata, update_metadata
from ..models import FlvHeader, ScriptTag
from .analyse import KeyFramesDict
from .typing import FLVStream, FLVStreamItem

__all__ = ('Injector',)


class Injector:
    def __init__(self, metadata_provider: Callable[[Dict[str, Any]], Dict[str, Any]]) -> None:
        self._metadata_provider = metadata_provider

    def __call__(self, source: FLVStream) -> FLVStream:
        index = 0

        def on_subscribe() -> None:
            nonlocal index
            index = 0

        def on_next(observer: abc.ObserverBase[FLVStreamItem], item: FLVStreamItem) -> None:
            nonlocal index
            if isinstance(item, FlvHeader):
                index = 0
                observer.on_next(item)
                return
            tag = item
            index += 1
            if index == 1:
                if is_metadata_tag(tag):
                    tag = self._inject_metadata(tag)
                    logger.debug('Injected metadata into the metadata tag')
                else:
                    logger.debug('No metadata tag in the stream')
                    observer.on_next(self._make_metadata_tag())
                    logger.debug('Inserted the artificial metadata tag')
            observer.on_next(tag)

        return pipe_operator(source, on_next, on_subscribe=on_subscribe)

    def _inject_metadata(self, tag: ScriptTag) -> ScriptTag:
        old_md = parse_metadata(tag)
        final_md = {'duration': 0.0, 'filesize': 0.0, **old_md, **self._metadata_provider(old_md.copy())}
        new_tag = enrich_metadata(tag, final_md, offset=tag.offset)
        if 'keyframes' in final_md:
            keyframes = cast(KeyFramesDict, final_md['keyframes'])
            offset = new_tag.tag_size - tag.tag_size
            keyframes['filepositions'] = [p + offset for p in keyframes['filepositions']]
            if 'lastkeyframelocation' in final_md:
                final_md['lastkeyframelocation'] = keyframes['filepositions'][-1]
            new_tag = update_metadata(new_tag, final_md)
        return new_tag

    def _make_metadata_tag(self) -> ScriptTag:
        return create_metadata_tag({'duration': 0.0, 'filesize': 0.0, **self._metadata_provider({})})
