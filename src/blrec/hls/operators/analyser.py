from __future__ import annotations

from typing import Union

import attr
from reactivex import Observable

from blrec.utils.operators import pipe_operator

from .playlist_dumper import PlaylistDumper
from .prober import Prober, StreamProfile
from .segment_dumper import SegmentDumper
from .segment_fetcher import InitSectionData, SegmentData

__all__ = ('Analyser', 'MetaData')


@attr.s(auto_attribs=True, slots=True, frozen=True, kw_only=True)
class MetaData:
    duration: float
    filesize: int
    width: int
    height: int


class Analyser:
    def __init__(
        self, playlist_dumper: PlaylistDumper, segment_dumper: SegmentDumper, prober: Prober
    ) -> None:
        self._playlist_dumper = playlist_dumper
        self._segment_dumper = segment_dumper
        self._prober = prober
        self._reset()
        self._prober.profiles.subscribe(self._on_profile_updated)

    def _reset(self) -> None:
        self._video_width: int = 0
        self._video_height: int = 0

    def _on_profile_updated(self, profile: StreamProfile) -> None:
        video = next((s for s in profile.get('streams', []) if s.get('codec_type') == 'video'), None)
        if video is not None:
            self._video_width = video.get('width', 0)
            self._video_height = video.get('height', 0)

    def make_metadata(self) -> MetaData:
        return MetaData(
            duration=self._playlist_dumper.duration,
            filesize=self._segment_dumper.filesize,
            width=self._video_width,
            height=self._video_height,
        )

    def __call__(
        self, source: Observable[Union[InitSectionData, SegmentData]]
    ) -> Observable[Union[InitSectionData, SegmentData]]:
        return pipe_operator(source, on_subscribe=self._reset, on_dispose=self._reset)
