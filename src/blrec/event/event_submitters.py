from __future__ import annotations

from typing import TYPE_CHECKING, Any, List

from ..bili.live import Live
from ..bili.live_monitor import LiveEventListener
from ..bili.models import RoomInfo
from ..core.recorder import RecorderEventListener
from ..disk_space import SpaceEventListener
from ..postprocess import PostprocessorEventListener
from . import models as m
from .event_center import EventCenter

if TYPE_CHECKING:
    from ..bili.live_monitor import LiveMonitor
    from ..core.recorder import Recorder
    from ..disk_space import DiskUsage, SpaceMonitor
    from ..postprocess import Postprocessor

__all__ = ('LiveEventSubmitter', 'SpaceEventSubmitter', 'PostprocessorEventSubmitter')

event_center = EventCenter.get_instance()


def _submit(event_cls: Any, data_cls: Any, *args: Any) -> None:
    event_center.submit(event_cls.from_data(data_cls(*args)))


class LiveEventSubmitter(LiveEventListener):
    def __init__(self, live_monitor: LiveMonitor) -> None:
        super().__init__()
        live_monitor.add_listener(self)

    async def on_live_began(self, live: Live) -> None:
        _submit(m.LiveBeganEvent, m.LiveBeganEventData, live.user_info, live.room_info)

    async def on_live_ended(self, live: Live) -> None:
        _submit(m.LiveEndedEvent, m.LiveEndedEventData, live.user_info, live.room_info)

    async def on_room_changed(self, room_info: RoomInfo) -> None:
        _submit(m.RoomChangeEvent, m.RoomChangeEventData, room_info)


class RecorderEventSubmitter(RecorderEventListener):
    def __init__(self, recorder: Recorder) -> None:
        super().__init__()
        recorder.add_listener(self)

    async def on_recording_started(self, recorder: Recorder) -> None:
        _submit(m.RecordingStartedEvent, m.RecordingStartedEventData, recorder.live.room_info)

    async def on_recording_finished(self, recorder: Recorder) -> None:
        _submit(m.RecordingFinishedEvent, m.RecordingFinishedEventData, recorder.live.room_info)

    async def on_recording_cancelled(self, recorder: Recorder) -> None:
        _submit(m.RecordingCancelledEvent, m.RecordingCancelledEventData, recorder.live.room_info)

    async def on_video_file_created(self, recorder: Recorder, path: str) -> None:
        _submit(m.VideoFileCreatedEvent, m.VideoFileCreatedEventData, recorder.live.room_id, path)

    async def on_video_file_completed(self, recorder: Recorder, path: str) -> None:
        _submit(m.VideoFileCompletedEvent, m.VideoFileCompletedEventData, recorder.live.room_id, path)

    async def on_danmaku_file_created(self, recorder: Recorder, path: str) -> None:
        _submit(m.DanmakuFileCreatedEvent, m.DanmakuFileCreatedEventData, recorder.live.room_id, path)

    async def on_danmaku_file_completed(self, recorder: Recorder, path: str) -> None:
        _submit(m.DanmakuFileCompletedEvent, m.DanmakuFileCompletedEventData, recorder.live.room_id, path)

    async def on_raw_danmaku_file_created(self, recorder: Recorder, path: str) -> None:
        _submit(m.RawDanmakuFileCreatedEvent, m.RawDanmakuFileCreatedEventData, recorder.live.room_id, path)

    async def on_raw_danmaku_file_completed(self, recorder: Recorder, path: str) -> None:
        _submit(m.RawDanmakuFileCompletedEvent, m.RawDanmakuFileCompletedEventData, recorder.live.room_id, path)

    async def on_cover_image_downloaded(self, recorder: Recorder, path: str) -> None:
        _submit(m.CoverImageDownloadedEvent, m.CoverImageDownloadedEventData, recorder.live.room_id, path)


class PostprocessorEventSubmitter(PostprocessorEventListener):
    def __init__(self, postprocessor: Postprocessor) -> None:
        super().__init__()
        postprocessor.add_listener(self)

    async def on_video_postprocessing_completed(self, postprocessor: Postprocessor, path: str) -> None:
        _submit(
            m.VideoPostprocessingCompletedEvent,
            m.VideoPostprocessingCompletedEventData,
            postprocessor.recorder.live.room_id,
            path,
        )

    async def on_postprocessing_completed(self, postprocessor: Postprocessor, files: List[str]) -> None:
        _submit(
            m.PostprocessingCompletedEvent,
            m.PostprocessingCompletedEventData,
            postprocessor.recorder.live.room_id,
            files,
        )


class SpaceEventSubmitter(SpaceEventListener):
    def __init__(self, space_monitor: SpaceMonitor) -> None:
        super().__init__()
        space_monitor.add_listener(self)

    async def on_space_no_enough(self, path: str, threshold: int, disk_usage: DiskUsage) -> None:
        _submit(m.SpaceNoEnoughEvent, m.SpaceNoEnoughEventData, path, threshold, disk_usage)
