from __future__ import annotations

from typing import Optional

import m3u8
from loguru import logger
from reactivex import Observable, abc
from reactivex import operators as ops

from blrec.core import operators as core_ops
from blrec.utils import operators as utils_ops

from ..exceptions import NoNewSegments
from ..helpler import sequence_number_of

__all__ = ('PlaylistResolver',)


class PlaylistResolver:
    def __init__(self, stream_url_resolver: core_ops.StreamURLResolver) -> None:
        self._stream_url_resolver = stream_url_resolver
        self._last_media_sequence: int = 0
        self._last_sequence_number: Optional[int] = None
        self._last_playlist_endlist: bool = False
        self._after_endlist_reset: bool = False

    def __call__(self, source: Observable[m3u8.M3U8]) -> Observable[m3u8.Segment]:
        return self._solve(source).pipe(
            ops.do_action(on_error=self._before_retry),
            utils_ops.retry(should_retry=self._should_retry),
        )

    def _solve(self, source: Observable[m3u8.M3U8]) -> Observable[m3u8.Segment]:
        self._last_media_sequence = 0
        self._last_sequence_number = None
        self._last_playlist_endlist = False
        self._after_endlist_reset = False
        attempts = 0

        def on_next(observer: abc.ObserverBase[m3u8.Segment], playlist: m3u8.M3U8) -> None:
            nonlocal attempts
            discontinuity = False
            is_endlist = bool(playlist.is_endlist)

            if self._after_endlist_reset:
                self._after_endlist_reset = False
                if is_endlist and not self._stream_url_resolver.is_room_living():
                    logger.debug('Skipping residual ENDLIST playlist after stream ended')
                    self._last_playlist_endlist = True
                    attempts += 1
                    if attempts > 3:
                        attempts = 0
                        observer.on_error(NoNewSegments())
                    return

            self._last_playlist_endlist = is_endlist
            if is_endlist:
                logger.debug('Playlist ended')

            if playlist.media_sequence < self._last_media_sequence:
                logger.warning(
                    f'Segments discontinuous: last media sequence: {self._last_media_sequence}, '
                    f'current media sequence: {playlist.media_sequence}'
                )
                discontinuity = True
                self._last_sequence_number = None
            self._last_media_sequence = playlist.media_sequence

            new_segments = []
            for seg in playlist.segments:
                num = sequence_number_of(seg.uri)
                if self._last_sequence_number is not None:
                    if num <= self._last_sequence_number:
                        continue
                    if num == self._last_sequence_number + 1:
                        discontinuity = False
                    else:
                        logger.warning(
                            f'Segments discontinuous: last sequence number: {self._last_sequence_number}, '
                            f'current sequence number: {num}'
                        )
                        discontinuity = True
                seg.discontinuity = discontinuity
                seg.custom_parser_values['playlist'] = playlist
                new_segments.append(seg)
                self._last_sequence_number = num

            if not new_segments:
                attempts += 1
                if attempts > 3:
                    attempts = 0
                    observer.on_error(NoNewSegments())
                return
            attempts = 0
            for seg in new_segments:
                observer.on_next(seg)

        def on_subscribe() -> None:
            nonlocal attempts
            attempts = 0

        return utils_ops.pipe_operator(source, on_next, on_subscribe=on_subscribe)  # type: ignore[arg-type, return-value]

    def _should_retry(self, exc: Exception) -> bool:
        return isinstance(exc, NoNewSegments)

    def _before_retry(self, exc: Exception) -> None:
        if isinstance(exc, NoNewSegments):
            self._after_endlist_reset = self._last_playlist_endlist
            logger.warning('No new segments received, trying to update the stream url.')
            self._stream_url_resolver.reset()
