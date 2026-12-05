from __future__ import annotations

import os
from typing import Optional

from reactivex import abc
from tqdm import tqdm

from blrec.bili.live import Live
from blrec.flv.operators.typing import FLVStream, FLVStreamItem
from blrec.utils.operators import pipe_operator

__all__ = ('ProgressBar',)

DISPLAY_PROGRESS = bool(os.environ.get('BLREC_PROGRESS'))


class ProgressBar:
    def __init__(self, live: Live) -> None:
        self._live = live
        self._pbar: Optional[tqdm] = None

    def update_bar_info(self) -> None:
        if self._pbar is not None:
            self._pbar.set_postfix_str(self._make_pbar_postfix())

    def _close_pbar(self) -> None:
        if self._pbar is not None:
            self._pbar.close()
            self._pbar = None

    def __call__(self, source: FLVStream) -> FLVStream:
        def on_subscribe() -> None:
            self._pbar = tqdm(
                desc='Recording',
                unit='B',
                unit_scale=True,
                unit_divisor=1024,
                postfix=self._make_pbar_postfix(),
                disable=not DISPLAY_PROGRESS,
            )

        def on_next(observer: abc.ObserverBase[FLVStreamItem], item: FLVStreamItem) -> None:
            if self._pbar is not None:
                self._pbar.update(len(item))
            observer.on_next(item)

        def on_completed(observer: abc.ObserverBase[FLVStreamItem]) -> None:
            self._close_pbar()
            observer.on_completed()

        return pipe_operator(
            source, on_next, on_completed=on_completed, on_subscribe=on_subscribe, on_dispose=self._close_pbar
        )

    def _make_pbar_postfix(self) -> str:
        return f'{self._live.room_info.room_id} - {self._live.user_info.name}: {self._live.room_info.title}'
