from __future__ import annotations

import uuid
from abc import ABC
from datetime import datetime, timedelta, timezone
from typing import TYPE_CHECKING, Any, Dict, Generic, List, Type, TypeVar

import attr

if TYPE_CHECKING:
    from ..bili.models import RoomInfo, UserInfo
    from ..disk_space.space_monitor import DiskUsage

from ..exception import format_exception

_D = TypeVar('_D', bound='BaseEventData')
_E = TypeVar('_E')


class BaseEventData(ABC):
    pass


def value_serializer(instance: Any, attribute: Any, value: Any) -> Any:
    return str(value) if isinstance(value, (uuid.UUID, datetime)) else value


@attr.s(auto_attribs=True, slots=True, frozen=True, kw_only=True)
class BaseEvent(Generic[_D]):
    type: str
    id: uuid.UUID
    date: datetime
    data: _D

    @classmethod
    def from_data(cls: Type[_E], data: _D) -> _E:
        return cls(  # type: ignore
            id=uuid.uuid1(), date=datetime.now(timezone(timedelta(hours=8))), data=data
        )

    def asdict(self) -> Dict[str, Any]:
        return attr.asdict(self, value_serializer=value_serializer)


def _make_event(name: str, data_cls: Type[_D]) -> Any:
    return attr.make_class(
        name,
        {'type': attr.ib(default=name), 'data': attr.ib()},
        bases=(BaseEvent,),
        slots=True,
        frozen=True,
        kw_only=True,
    )


@attr.s(auto_attribs=True, slots=True, frozen=True)
class LiveBeganEventData(BaseEventData):
    user_info: UserInfo
    room_info: RoomInfo


@attr.s(auto_attribs=True, slots=True, frozen=True)
class LiveEndedEventData(LiveBeganEventData):
    pass


@attr.s(auto_attribs=True, slots=True, frozen=True)
class _RoomInfoEventData(BaseEventData):
    room_info: RoomInfo


@attr.s(auto_attribs=True, slots=True, frozen=True)
class _RoomPathEventData(BaseEventData):
    room_id: int
    path: str


class RoomChangeEventData(_RoomInfoEventData):
    pass


class RecordingStartedEventData(_RoomInfoEventData):
    pass


class RecordingFinishedEventData(_RoomInfoEventData):
    pass


class RecordingCancelledEventData(_RoomInfoEventData):
    pass


class VideoFileCreatedEventData(_RoomPathEventData):
    pass


class VideoFileCompletedEventData(_RoomPathEventData):
    pass


class DanmakuFileCreatedEventData(_RoomPathEventData):
    pass


class DanmakuFileCompletedEventData(_RoomPathEventData):
    pass


class RawDanmakuFileCreatedEventData(_RoomPathEventData):
    pass


class RawDanmakuFileCompletedEventData(_RoomPathEventData):
    pass


class CoverImageDownloadedEventData(_RoomPathEventData):
    pass


class VideoPostprocessingCompletedEventData(_RoomPathEventData):
    pass


@attr.s(auto_attribs=True, slots=True, frozen=True)
class PostprocessingCompletedEventData(BaseEventData):
    room_id: int
    files: List[str]


@attr.s(auto_attribs=True, slots=True, frozen=True)
class SpaceNoEnoughEventData(BaseEventData):
    path: str
    threshold: int
    usage: DiskUsage


@attr.s(auto_attribs=True, slots=True, frozen=True)
class ErrorData(BaseEventData):
    name: str
    detail: str

    @classmethod
    def from_exc(cls, exc: BaseException) -> ErrorData:
        return cls(name=type(exc).__name__, detail=format_exception(exc))


LiveBeganEvent = _make_event('LiveBeganEvent', LiveBeganEventData)
LiveEndedEvent = _make_event('LiveEndedEvent', LiveEndedEventData)
RoomChangeEvent = _make_event('RoomChangeEvent', RoomChangeEventData)
RecordingStartedEvent = _make_event('RecordingStartedEvent', RecordingStartedEventData)
RecordingFinishedEvent = _make_event('RecordingFinishedEvent', RecordingFinishedEventData)
RecordingCancelledEvent = _make_event('RecordingCancelledEvent', RecordingCancelledEventData)
VideoFileCreatedEvent = _make_event('VideoFileCreatedEvent', VideoFileCreatedEventData)
VideoFileCompletedEvent = _make_event('VideoFileCompletedEvent', VideoFileCompletedEventData)
DanmakuFileCreatedEvent = _make_event('DanmakuFileCreatedEvent', DanmakuFileCreatedEventData)
DanmakuFileCompletedEvent = _make_event('DanmakuFileCompletedEvent', DanmakuFileCompletedEventData)
RawDanmakuFileCreatedEvent = _make_event('RawDanmakuFileCreatedEvent', RawDanmakuFileCreatedEventData)
RawDanmakuFileCompletedEvent = _make_event('RawDanmakuFileCompletedEvent', RawDanmakuFileCompletedEventData)
CoverImageDownloadedEvent = _make_event('CoverImageDownloadedEvent', CoverImageDownloadedEventData)
VideoPostprocessingCompletedEvent = _make_event('VideoPostprocessingCompletedEvent', VideoPostprocessingCompletedEventData)
PostprocessingCompletedEvent = _make_event('PostprocessingCompletedEvent', PostprocessingCompletedEventData)
SpaceNoEnoughEvent = _make_event('SpaceNoEnoughEvent', SpaceNoEnoughEventData)
Error = _make_event('Error', ErrorData)
