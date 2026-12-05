import io
from typing import Callable, Optional, Tuple

from loguru import logger
from reactivex import Observable, Subject, abc

from blrec.utils.operators import pipe_operator

from ..io import FlvWriter
from ..models import FlvHeader
from .typing import FLVStream, FLVStreamItem

__all__ = ('Dumper',)


class Dumper:
    def __init__(self, path_provider: Callable[..., Tuple[str, int]], buffer_size: Optional[int] = None) -> None:
        self.buffer_size = buffer_size or io.DEFAULT_BUFFER_SIZE
        self._path_provider = path_provider
        self._file_opened: Subject[Tuple[str, int]] = Subject()
        self._file_closed: Subject[str] = Subject()
        self._size_updates: Subject[int] = Subject()
        self._timestamp_updates: Subject[int] = Subject()
        self._reset()

    def _reset(self) -> None:
        self._path: str = ''
        self._file: Optional[io.BufferedReader] = None
        self._flv_writer: Optional[FlvWriter] = None

    @property
    def path(self) -> str:
        return self._path

    @property
    def file_opened(self) -> Observable[Tuple[str, int]]:
        return self._file_opened

    @property
    def file_closed(self) -> Observable[str]:
        return self._file_closed

    @property
    def size_updates(self) -> Observable[int]:
        return self._size_updates

    @property
    def timestamp_updates(self) -> Observable[int]:
        return self._timestamp_updates

    def _open_file(self) -> None:
        self._path, timestamp = self._path_provider()
        self._file = open(self._path, 'wb', buffering=self.buffer_size)  # type: ignore
        logger.debug(f'Opened file: {self._path}')
        self._file_opened.on_next((self._path, timestamp))

    def _close_file(self) -> None:
        if self._file is not None and not self._file.closed:
            self._file.close()
            logger.debug(f'Closed file: {self._path}')
            self._file_closed.on_next(self._path)

    def _close_and_reset(self) -> None:
        self._close_file()
        self._reset()

    def __call__(self, source: FLVStream) -> FLVStream:
        def on_next(observer: abc.ObserverBase[FLVStreamItem], item: FLVStreamItem) -> None:
            try:
                if isinstance(item, FlvHeader):
                    self._close_file()
                    self._open_file()
                    assert self._file is not None
                    self._flv_writer = FlvWriter(self._file)
                    self._size_updates.on_next(self._flv_writer.write_header(item))
                    self._timestamp_updates.on_next(0)
                elif self._flv_writer is not None:
                    self._size_updates.on_next(self._flv_writer.write_tag(item))
                    self._timestamp_updates.on_next(item.timestamp)
                observer.on_next(item)
            except Exception as e:
                self._close_and_reset()
                observer.on_error(e)

        def on_completed(observer: abc.ObserverBase[FLVStreamItem]) -> None:
            self._close_and_reset()
            observer.on_completed()

        def on_error(observer: abc.ObserverBase[FLVStreamItem], e: Exception) -> None:
            self._close_and_reset()
            observer.on_error(e)

        return pipe_operator(
            source,
            on_next,
            on_error=on_error,
            on_completed=on_completed,
            on_subscribe=self._close_and_reset,
            on_dispose=self._close_and_reset,
        )
