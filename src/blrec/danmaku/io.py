from __future__ import annotations

import asyncio
import html
import unicodedata
from datetime import datetime, timedelta, timezone
from typing import Any, AsyncIterator, Final, List, Optional

import aiofiles
import attr
from lxml import etree

from .models import Danmu, GiftSendRecord, GuardBuyRecord, Metadata, SuperChatRecord, UserToast
from .typing import Element

__all__ = 'DanmakuReader', 'DanmakuWriter'


class DanmakuReader:
    def __init__(self, path: str) -> None:
        self._path = path

    async def __aenter__(self) -> DanmakuReader:
        await self.init()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        pass

    async def init(self) -> None:
        self._tree = await asyncio.get_running_loop().run_in_executor(None, etree.parse, self._path)

    async def read_metadata(self) -> Metadata:
        return await asyncio.get_running_loop().run_in_executor(None, self._read_metadata)

    async def read_danmus(self) -> AsyncIterator[Danmu]:
        elems: List[Element] = await asyncio.get_running_loop().run_in_executor(None, self._tree.xpath, '/i/d')
        for elem in elems:
            yield self._make_danmu(elem)

    def _read_metadata(self) -> Metadata:
        get = lambda name: self._tree.xpath(f'/i/metadata/{name}')[0].text
        return Metadata(
            user_name=get('user_name'),
            room_id=int(get('room_id')),
            room_title=get('room_title'),
            area=get('area'),
            parent_area=get('parent_area'),
            live_start_time=int(datetime.fromisoformat(get('live_start_time')).timestamp()),
            record_start_time=int(datetime.fromisoformat(get('record_start_time')).timestamp()),
            recorder=get('recorder'),
        )

    def _make_danmu(self, elem: Element) -> Danmu:
        p = elem.get('p').split(',')
        return Danmu(
            stime=float(p[0]), mode=int(p[1]), size=int(p[2]), color=int(p[3]),
            date=int(p[4]), pool=int(p[5]), uid_hash=p[6], uid=elem.get('uid'),
            uname=elem.get('user'), dmid=int(p[7]), text=elem.text,
        )


class DanmakuWriter:
    _XML_HEAD: Final[str] = (
        '<?xml version="1.0" encoding="UTF-8"?>\n'
        '<i>\n'
        '    <chatserver>chat.bilibili.com</chatserver>\n'
        '    <chatid>0</chatid>\n'
        '    <mission>0</mission>\n'
        '    <maxlimit>0</maxlimit>\n'
        '    <state>0</state>\n'
        '    <real_name>0</real_name>\n'
        '    <source>e-r</source>\n'
    )

    def __init__(self, path: str):
        self._path = path

    async def __aenter__(self) -> DanmakuWriter:
        await self.init()
        return self

    async def __aexit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        await self.complete()

    async def init(self) -> None:
        self._file = await aiofiles.open(self._path, 'wt', encoding='utf8')
        await self._file.write(self._XML_HEAD)

    async def complete(self) -> None:
        await self._file.write('</i>')
        await self._file.close()

    async def write_metadata(self, metadata: Metadata) -> None:
        await self._file.write(self._serialize_metadata(metadata))

    async def write_danmu(self, danmu: Danmu) -> None:
        await self._file.write(self._serialize_danmu(danmu))

    async def write_user_toast(self, toast: UserToast) -> None:
        await self._file.write(self._serialize_record('toast', toast, text_field='msg'))

    async def write_gift_send_record(self, record: GiftSendRecord) -> None:
        await self._file.write(self._serialize_record('gift', record))

    async def write_guard_buy_record(self, record: GuardBuyRecord) -> None:
        await self._file.write(self._serialize_record('guard', record))

    async def write_super_chat_record(self, record: SuperChatRecord) -> None:
        await self._file.write(self._serialize_record('sc', record, text_field='message'))

    def _serialize_metadata(self, metadata: Metadata) -> str:
        tz = timezone(timedelta(hours=8))
        live_ts = datetime.fromtimestamp(metadata.live_start_time, tz).isoformat()
        rec_ts = datetime.fromtimestamp(metadata.record_start_time, tz).isoformat()
        return (
            '    <metadata>\n'
            f'        <user_name>{html.escape(metadata.user_name)}</user_name>\n'
            f'        <room_id>{metadata.room_id}</room_id>\n'
            f'        <room_title>{html.escape(metadata.room_title)}</room_title>\n'
            f'        <area>{html.escape(metadata.area)}</area>\n'
            f'        <parent_area>{html.escape(metadata.parent_area)}</parent_area>\n'
            f'        <live_start_time>{live_ts}</live_start_time>\n'
            f'        <record_start_time>{rec_ts}</record_start_time>\n'
            f'        <recorder>{metadata.recorder}</recorder>\n'
            '    </metadata>\n'
        )

    def _serialize_danmu(self, dm: Danmu) -> str:
        attrib = {
            'p': f'{dm.stime:.3f},{dm.mode},{dm.size},{dm.color},{dm.date},{dm.pool},{dm.uid_hash},{dm.dmid}',
            'uid': str(dm.uid),
            'user': dm.uname,
        }
        try:
            elem = etree.Element('d', attrib=attrib)
        except ValueError:
            attrib['user'] = remove_control_characters(dm.uname)
            elem = etree.Element('d', attrib=attrib)
        try:
            elem.text = dm.text
        except ValueError:
            elem.text = remove_control_characters(dm.text)
        return '    ' + etree.tostring(elem, encoding='utf8').decode() + '\n'

    def _serialize_record(self, tag: str, record: Any, *, text_field: Optional[str] = None) -> str:
        attrib = attr.asdict(
            record,
            filter=(lambda a, _v: a.name != text_field) if text_field else None,
            value_serializer=record_value_serializer,
        )
        elem = etree.Element(tag, attrib=attrib)
        if text_field:
            elem.text = remove_control_characters(getattr(record, text_field))
        return '    ' + etree.tostring(elem, encoding='utf8').decode() + '\n'


def record_value_serializer(instance: Any, attribute: attr.Attribute[Any], value: Any) -> Any:
    if attribute.name == 'ts':
        return f'{value:.3f}'
    if attribute.name == 'cointype':
        return '金瓜子' if value == 'gold' else '银瓜子'
    return remove_control_characters(value if isinstance(value, str) else str(value))


def remove_control_characters(s: str) -> str:
    return ''.join(c for c in s if unicodedata.category(c) != 'Cc')
