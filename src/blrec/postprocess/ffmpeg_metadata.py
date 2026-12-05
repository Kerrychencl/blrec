from __future__ import annotations

import asyncio
import json
import os
from decimal import Decimal
from typing import Any, Dict, Iterable, List, Tuple, cast

import aiofiles
import m3u8
from loguru import logger

from blrec.flv.helpers import make_comment_for_joinpoints
from blrec.flv.operators import JoinPoint
from blrec.flv.utils import format_timestamp
from blrec.path.helpers import ffmpeg_metadata_path, playlist_path

from .helpers import get_extra_metadata, get_metadata, get_record_metadata


def _format_ffmetadata(metadata: Dict[str, Any], comment: str, chapters: str) -> str:
    escaped_comment = '\\\n'.join(comment.splitlines())
    return (
        ';FFMETADATA1\n'
        f"Title={metadata['Title']}\n"
        f"Artist={metadata['Artist']}\n"
        f"Date={metadata['Date']}\n"
        '# Description may be truncated!\n'
        f"Description={json.dumps(metadata['description'], ensure_ascii=False)}\n"
        f'Comment={escaped_comment}\n\n'
        f'{chapters}\n'
    )


def _make_chapters(timestamps: Iterable[int], end_timestamp: int) -> str:
    points = list(timestamps)
    if not points:
        return ''
    points = [0, *points, end_timestamp]
    blocks = []
    for i in range(1, len(points)):
        start, end = points[i - 1], points[i]
        if end < start:
            logger.warning(f'Chapter end time {end} before start {start}')
            end = start
        blocks.append(f'[CHAPTER]\nTIMEBASE=1/1000\nSTART={start}\nEND={end}\ntitle=segment \\#{i}\n')
    return ''.join(blocks)


async def make_metadata_file(video_path: str) -> str:
    path = ffmpeg_metadata_path(video_path)
    async with aiofiles.open(path, 'wb') as file:
        _, ext = os.path.splitext(video_path)
        if ext == '.flv':
            content = await _make_metadata_content_for_flv(video_path)
        elif ext == '.m4s':
            content = await _make_metadata_content_for_m3u8(playlist_path(video_path))
        else:
            raise NotImplementedError(video_path)
        await file.write(content.encode(encoding='utf8'))
    return path


async def _make_metadata_content_for_flv(flv_path: str) -> str:
    metadata = await get_metadata(flv_path)
    try:
        extra = await get_extra_metadata(flv_path)
    except Exception as e:
        logger.warning(f'Failed to get extra metadata: {repr(e)}')
        extra = {}

    comment = cast(str, metadata.get('Comment', ''))
    chapters = ''
    if join_points := extra.get('joinpoints'):
        jps = list(map(JoinPoint.from_metadata_value, join_points))
        comment += '\n\n' + make_comment_for_joinpoints(jps)
        last_ts = int(cast(float, extra.get('duration') or metadata.get('duration')) * 1000)
        chapters = _make_chapters((int(p.timestamp) for p in jps if not p.seamless), last_ts)
    return _format_ffmetadata(metadata, comment, chapters)


async def _make_metadata_content_for_m3u8(m3u8_path: str) -> str:
    metadata = await get_record_metadata(m3u8_path)
    comment = cast(str, metadata.get('Comment', ''))
    chapters = ''
    timestamps, duration = await _get_discontinuities(m3u8_path)
    if timestamps:
        comment += '\n\nHLS片段不连续位置：\n' + '\n'.join(f'时间戳：{format_timestamp(ts)}' for ts in timestamps)
        chapters = _make_chapters(timestamps, int(duration * 1000))
    return _format_ffmetadata(metadata, comment, chapters)


async def _get_discontinuities(m3u8_path: str) -> Tuple[List[int], float]:
    async with aiofiles.open(m3u8_path, encoding='utf8') as file:
        playlist = await asyncio.get_running_loop().run_in_executor(None, m3u8.loads, await file.read())
    duration = Decimal()
    timestamps: List[int] = []
    for seg in playlist.segments:
        if seg.discontinuity:
            timestamps.append(int(duration * 1000))
        duration += Decimal(str(seg.duration))
    return timestamps, float(duration)
