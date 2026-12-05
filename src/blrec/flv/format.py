from io import SEEK_CUR, BytesIO
from typing import cast

import attr

from .exceptions import FlvDataError, FlvHeaderError, FlvTagError
from .io_protocols import RandomIO
from .models import (
    AUDIO_TAG_HEADER_SIZE,
    TAG_HEADER_SIZE,
    VIDEO_TAG_HEADER_SIZE,
    AACPacketType,
    AudioTag,
    AudioTagHeader,
    AVCPacketType,
    CodecID,
    FlvHeader,
    FlvTag,
    FlvTagHeader,
    FrameType,
    ScriptTag,
    SoundFormat,
    SoundRate,
    SoundSize,
    SoundType,
    TagType,
    VideoTag,
    VideoTagHeader,
)
from .struct_io import StructReader, StructWriter

__all__ = 'FlvParser', 'FlvDumper'


class FlvParser:
    def __init__(
        self, stream: RandomIO, backup_timestamp: bool = False, restore_timestamp: bool = False
    ) -> None:
        self._stream = stream
        self._backup_timestamp = backup_timestamp
        self._restore_timestamp = restore_timestamp
        self._reader = StructReader(stream)

    def parse_header(self) -> FlvHeader:
        signature = self._reader.read(3).decode()
        if signature != 'FLV':
            raise FlvHeaderError(signature)
        return FlvHeader(signature, self._reader.read_ui8(), self._reader.read_ui8(), self._reader.read_ui32())

    def parse_previous_tag_size(self) -> int:
        return self._reader.read_ui32()

    def _read_body(self, size: int, no_body: bool) -> bytes:
        if no_body:
            self._stream.seek(size, SEEK_CUR)
            return b''
        return self._reader.read(size)

    def parse_tag(self, *, no_body: bool = False) -> FlvTag:
        offset = self._stream.tell()
        tag_header = self.parse_flv_tag_header(self._reader.read(TAG_HEADER_SIZE))
        if tag_header.data_size <= 0:
            raise FlvTagError('No tag data', tag_header)

        if tag_header.tag_type == TagType.AUDIO:
            header_data = self._reader.read(AUDIO_TAG_HEADER_SIZE)
            body = self._read_body(tag_header.data_size - AUDIO_TAG_HEADER_SIZE, no_body)
            return AudioTag(
                offset=offset, **attr.asdict(tag_header), **attr.asdict(self.parse_audio_tag_header(header_data)), body=body
            )
        if tag_header.tag_type == TagType.VIDEO:
            header_data = self._reader.read(VIDEO_TAG_HEADER_SIZE)
            body = self._read_body(tag_header.data_size - VIDEO_TAG_HEADER_SIZE, no_body)
            return VideoTag(
                offset=offset, **attr.asdict(tag_header), **attr.asdict(self.parse_video_tag_header(header_data)), body=body
            )
        if tag_header.tag_type == TagType.SCRIPT:
            return ScriptTag(offset=offset, **attr.asdict(tag_header), body=self._read_body(tag_header.data_size, no_body))
        raise FlvDataError(f'Unsupported tag type: {tag_header.tag_type}')

    def parse_flv_tag_header(self, data: bytes) -> FlvTagHeader:
        reader = StructReader(BytesIO(data))
        flag = reader.read_ui8()
        filtered = bool(flag & 0b0010_0000)
        if filtered:
            raise FlvDataError('Unsupported Filtered FLV Tag', data)
        tag_type = TagType(flag & 0b0001_1111)
        data_size = reader.read_ui24()
        ts_low = reader.read_ui24()
        ts_ext = reader.read_ui8()
        stream_id = reader.read_ui24()
        full_ts = (ts_ext << 24) | ts_low
        if self._backup_timestamp:
            return FlvTagHeader(filtered=filtered, tag_type=tag_type, data_size=data_size, timestamp=full_ts, stream_id=ts_low)
        if self._restore_timestamp:
            return FlvTagHeader(filtered=filtered, tag_type=tag_type, data_size=data_size, timestamp=stream_id, stream_id=stream_id)
        return FlvTagHeader(filtered=filtered, tag_type=tag_type, data_size=data_size, timestamp=full_ts, stream_id=stream_id)

    def parse_audio_tag_header(self, data: bytes) -> AudioTagHeader:
        reader = StructReader(BytesIO(data))
        flag = reader.read_ui8()
        sound_format = SoundFormat(flag >> 4)
        if sound_format != SoundFormat.AAC:
            raise FlvDataError(f'Unsupported sound format: {sound_format}', data)
        return AudioTagHeader(
            sound_format,
            SoundRate((flag >> 2) & 0b11),
            SoundSize((flag >> 1) & 0b1),
            SoundType(flag & 0b1),
            AACPacketType(reader.read_ui8()),
        )

    def parse_video_tag_header(self, data: bytes) -> VideoTagHeader:
        reader = StructReader(BytesIO(data))
        flag = reader.read_ui8()
        frame_type = FrameType(flag >> 4)
        codec_id = CodecID(flag & 0b1111)
        if codec_id != CodecID.AVC:
            raise FlvDataError(f'Unsupported video codec: {codec_id}', data)
        return VideoTagHeader(frame_type, codec_id, AVCPacketType(reader.read_ui8()), reader.read_ui24())


class FlvDumper:
    def __init__(self, stream: RandomIO) -> None:
        self._stream = stream
        self._writer = StructWriter(stream)

    def dump_header(self, flv_header: FlvHeader) -> None:
        self._writer.write(flv_header.signature.encode())
        self._writer.write_ui8(flv_header.version)
        self._writer.write_ui8(flv_header.type_flag)
        self._writer.write_ui32(flv_header.data_offset)

    def dump_previous_tag_size(self, size: int) -> None:
        self._writer.write_ui32(size)

    def dump_tag(self, tag: FlvTag) -> None:
        if tag.timestamp < 0:
            raise FlvDataError(f'Incorrect timestamp: {tag.timestamp}', tag)
        self.dump_flv_tag_header(tag)
        if tag.is_audio_tag():
            self.dump_audio_tag_header(cast(AudioTag, tag))
        elif tag.is_video_tag():
            self.dump_video_tag_header(cast(VideoTag, tag))
        elif not tag.is_script_tag():
            raise FlvDataError(f'Unsupported tag type: {tag.tag_type}')
        if tag.body:
            self._writer.write(tag.body)
        else:
            self._stream.seek(tag.tag_end_offset)

    def dump_flv_tag_header(self, tag: FlvTag) -> None:
        self._writer.write_ui8((int(tag.filtered) << 5) | tag.tag_type.value)
        self._writer.write_ui24(tag.data_size)
        self._writer.write_ui24(tag.timestamp & 0x00FFFFFF)
        self._writer.write_ui8(tag.timestamp >> 24)
        self._writer.write_ui24(tag.stream_id)

    def dump_audio_tag_header(self, tag: AudioTag) -> None:
        if tag.sound_format != SoundFormat.AAC:
            raise FlvDataError(f'Unsupported sound format: {tag.sound_format}', tag)
        self._writer.write_ui8(
            (tag.sound_format.value << 4)
            | (tag.sound_rate.value << 2)
            | (tag.sound_size.value << 1)
            | tag.sound_type.value
        )
        self._writer.write_ui8(tag.aac_packet_type)

    def dump_video_tag_header(self, tag: VideoTag) -> None:
        if tag.codec_id != CodecID.AVC:
            raise FlvDataError(f'Unsupported video codec: {tag.codec_id}', tag)
        self._writer.write_ui8((tag.frame_type.value << 4) | tag.codec_id.value)
        self._writer.write_ui8(tag.avc_packet_type.value)
        self._writer.write_ui24(tag.composition_time)
