import io
from pathlib import PurePath
from typing import Callable, Optional, Tuple, Union

import attr
from loguru import logger
from reactivex import Observable, Subject, abc
from reactivex.disposable import CompositeDisposable, Disposable, SerialDisposable

from blrec.utils.ffprobe import ffprobe

from .segment_fetcher import InitSectionData, SegmentData

__all__ = ('SegmentDumper',)


class SegmentDumper:
    def __init__(
        self, path_provider: Callable[[Optional[int]], Tuple[str, int]]
    ) -> None:
        self._path_provider = path_provider
        self._file_opened: Subject[Tuple[str, int]] = Subject()
        self._file_closed: Subject[str] = Subject()
        self._reset()

    def _reset(self) -> None:
        self._path: str = ''
        self._file: Optional[io.BufferedWriter] = None
        self._filesize: int = 0

    @property
    def path(self) -> str:
        return self._path

    @property
    def filesize(self) -> int:
        return self._filesize

    @property
    def file_opened(self) -> Observable[Tuple[str, int]]:
        return self._file_opened

    @property
    def file_closed(self) -> Observable[str]:
        return self._file_closed

    def __call__(
        self, source: Observable[Union[InitSectionData, SegmentData]]
    ) -> Observable[Union[InitSectionData, SegmentData]]:
        return self._dump(source)

    def _open_file(self) -> None:
        path, timestamp = self._path_provider()
        self._path = str(PurePath(path).with_suffix('.m4s'))
        self._file = open(self._path, 'wb')  # type: ignore
        logger.debug(f'Opened file: {self._path}')
        self._file_opened.on_next((self._path, timestamp))

    def _close_file(self) -> None:
        if self._file is not None and not self._file.closed:
            self._file.close()
            logger.debug(f'Closed file: {self._path}')
            self._file_closed.on_next(self._path)

    def _write_data(self, item: Union[InitSectionData, SegmentData]) -> Tuple[int, int]:
        assert self._file is not None
        offset = self._file.tell()
        size = self._file.write(item.payload)
        assert size == len(item)
        return offset, size

    def _update_filesize(self, size: int) -> None:
        self._filesize += size

    def _is_redundant(
        self, prev_init_item: Optional[InitSectionData], curr_init_item: InitSectionData
    ) -> bool:
        return (
            prev_init_item is not None
            and curr_init_item.payload == prev_init_item.payload
        )

    def _must_split_file(
        self, prev_init_item: Optional[InitSectionData], curr_init_item: InitSectionData
    ) -> bool:
        if prev_init_item is None:
            curr_profile = ffprobe(curr_init_item.payload)
            logger.debug(f'current init section profile: {curr_profile}')
            return True

        prev_profile = ffprobe(prev_init_item.payload)
        logger.debug(f'previous init section profile: {prev_profile}')
        curr_profile = ffprobe(curr_init_item.payload)
        logger.debug(f'current init section profile: {curr_profile}')

        if prev_init_item.payload == curr_init_item.payload:
            logger.debug('the current init section is identical to the previous one')
            return False

        prev_video_profile = next(
            (s for s in prev_profile.get('streams', []) if s.get('codec_type') == 'video'),
            None,
        )
        prev_audio_profile = next(
            (s for s in prev_profile.get('streams', []) if s.get('codec_type') == 'audio'),
            None,
        )

        curr_video_profile = next(
            (s for s in curr_profile.get('streams', []) if s.get('codec_type') == 'video'),
            None,
        )
        curr_audio_profile = next(
            (s for s in curr_profile.get('streams', []) if s.get('codec_type') == 'audio'),
            None,
        )

        if prev_video_profile and curr_video_profile:
            if (
                prev_video_profile.get('codec_name') != curr_video_profile.get('codec_name')
                or prev_video_profile.get('width') != curr_video_profile.get('width')
                or prev_video_profile.get('height') != curr_video_profile.get('height')
                or prev_video_profile.get('coded_width') != curr_video_profile.get('coded_width')
                or prev_video_profile.get('coded_height') != curr_video_profile.get('coded_height')
            ):
                logger.warning('Video parameters changed')
        elif bool(prev_video_profile) != bool(curr_video_profile):
            logger.warning('Video stream added or removed')

        if prev_audio_profile and curr_audio_profile:
            if (
                prev_audio_profile.get('codec_name') != curr_audio_profile.get('codec_name')
                or prev_audio_profile.get('channels') != curr_audio_profile.get('channels')
                or prev_audio_profile.get('sample_rate') != curr_audio_profile.get('sample_rate')
                or prev_audio_profile.get('bit_rate') != curr_audio_profile.get('bit_rate')
            ):
                logger.warning('Audio parameters changed')
        elif bool(prev_audio_profile) != bool(curr_audio_profile):
            logger.warning('Audio stream added or removed')

        logger.debug(
            'must split the file '
            'because the current init section is not identical to the previous one'
        )
        return True

    def _need_split_file(self, item: Union[InitSectionData, SegmentData]) -> bool:
        return item.segment.custom_parser_values.get('split', False)

    def _dump(
        self, source: Observable[Union[InitSectionData, SegmentData]]
    ) -> Observable[Union[InitSectionData, SegmentData]]:
        def subscribe(
            observer: abc.ObserverBase[Union[InitSectionData, SegmentData]],
            scheduler: Optional[abc.SchedulerBase] = None,
        ) -> abc.DisposableBase:
            disposed = False
            subscription = SerialDisposable()
            last_init_item: Optional[InitSectionData] = None
            pending_init: Optional[InitSectionData] = None
            pending_split: bool = False

            def on_next(item: Union[InitSectionData, SegmentData]) -> None:
                nonlocal last_init_item, pending_init, pending_split

                if isinstance(item, InitSectionData):
                    ref_init = pending_init if pending_init is not None else last_init_item
                    if self._is_redundant(ref_init, item):
                        if self._need_split_file(item):
                            pending_split = True
                        return

                    must_split = self._must_split_file(ref_init, item)
                    want_split = must_split or self._need_split_file(item)

                    if self._file is not None and want_split:
                        self._close_file()
                        self._reset()

                    pending_init = item
                    if want_split:
                        pending_split = True
                    return

                want_split = pending_split or self._need_split_file(item)
                need_open = self._file is None or want_split

                if need_open:
                    init_to_write = pending_init if pending_init is not None else last_init_item
                    assert init_to_write is not None
                    if self._file is not None:
                        self._close_file()
                        self._reset()
                    self._open_file()
                    try:
                        offset, size = self._write_data(init_to_write)
                        self._update_filesize(size)
                        observer.on_next(attr.evolve(init_to_write, offset=offset))
                        last_init_item = init_to_write
                        pending_init = None
                        pending_split = False

                        offset, size = self._write_data(item)
                        self._update_filesize(size)
                        observer.on_next(attr.evolve(item, offset=offset))
                    except Exception as e:
                        logger.error(f'Failed to write data: {repr(e)}')
                        self._close_file()
                        self._reset()
                        observer.on_error(e)
                    return

                try:
                    offset, size = self._write_data(item)
                    self._update_filesize(size)
                    observer.on_next(attr.evolve(item, offset=offset))
                except Exception as e:
                    logger.error(f'Failed to write data: {repr(e)}')
                    self._close_file()
                    self._reset()
                    observer.on_error(e)

            def on_completed() -> None:
                self._close_file()
                self._reset()
                observer.on_completed()

            def on_error(e: Exception) -> None:
                self._close_file()
                self._reset()
                observer.on_error(e)

            def dispose() -> None:
                nonlocal disposed
                nonlocal last_init_item, pending_init, pending_split
                disposed = True
                last_init_item = None
                pending_init = None
                pending_split = False
                self._close_file()
                self._reset()

            subscription.disposable = source.subscribe(
                on_next, on_error, on_completed, scheduler=scheduler
            )

            return CompositeDisposable(subscription, Disposable(dispose))

        return Observable(subscribe)
