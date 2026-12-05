import asyncio
import os
import shutil
import struct
from contextlib import suppress
from enum import Enum
from typing import Optional, Set, Tuple

import aiofiles
import aiohttp
from loguru import logger
from tenacity import retry, stop_after_attempt, wait_fixed

from blrec.bili.live import Live
from blrec.bili.net import connector, timeout
from blrec.event.event_emitter import EventEmitter, EventListener
from blrec.exception import submit_exception
from blrec.path import cover_path
from blrec.utils.hash import sha1sum
from blrec.utils.mixins import SwitchableMixin

from .stream_recorder import StreamRecorder, StreamRecorderEventListener

__all__ = (
    'CoverDownloader',
    'CoverDownloaderEventListener',
    'CoverSaveStrategy',
    'parse_image_size',
    'convert_cover_to_16_9',
)


def _get_cover_16_9_mode() -> str:
    mode = os.environ.get('BLREC_COVER_16_9_MODE', 'blur').strip().lower()
    if mode in ('blur', 'crop', 'off', '0', 'false', 'none'):
        return 'off' if mode in ('off', '0', 'false', 'none') else mode
    return 'blur'


def _keep_original_cover() -> bool:
    val = os.environ.get('BLREC_COVER_KEEP_ORIG', '0').strip().lower()
    return val in ('1', 'true', 'yes', 'on')


def parse_image_size(data: bytes) -> Optional[Tuple[int, int]]:
    """Pure-Python width/height reader for JPEG, PNG, and WebP headers."""
    if not data or len(data) < 24:
        return None

    # PNG
    if data[:8] == b'\x89PNG\r\n\x1a\n':
        w, h = struct.unpack('>II', data[16:24])
        return (w, h) if w > 0 and h > 0 else None

    # WebP
    if data[:4] == b'RIFF' and data[8:12] == b'WEBP':
        chunk = data[12:16]
        if chunk == b'VP8X' and len(data) >= 30:
            w = 1 + int.from_bytes(data[24:27], 'little')
            h = 1 + int.from_bytes(data[27:30], 'little')
            return (w, h) if w > 0 and h > 0 else None
        if chunk == b'VP8 ' and len(data) >= 30:
            w, h = struct.unpack('<HH', data[26:30])
            w &= 0x3FFF
            h &= 0x3FFF
            return (w, h) if w > 0 and h > 0 else None
        if chunk == b'VP8L' and len(data) >= 25:
            bits = struct.unpack('<I', data[21:25])[0]
            w = (bits & 0x3FFF) + 1
            h = ((bits >> 14) & 0x3FFF) + 1
            return (w, h) if w > 0 and h > 0 else None

    # JPEG
    if data[:2] == b'\xff\xd8':
        i = 2
        n = len(data)
        while i < n:
            while i < n and data[i] != 0xFF:
                i += 1
            while i < n and data[i] == 0xFF:
                i += 1
            if i >= n:
                break
            marker = data[i]
            i += 1
            if marker in (0xD8, 0xD9, 0x01) or (0xD0 <= marker <= 0xD7):
                continue
            if marker in (0xC0, 0xC1, 0xC2, 0xC3, 0xC5, 0xC6, 0xC7, 0xC9, 0xCA, 0xCB, 0xCD, 0xCE, 0xCF):
                if i + 7 <= n:
                    h, w = struct.unpack('>HH', data[i + 3 : i + 7])
                    return (w, h) if w > 0 and h > 0 else None
                return None
            if i + 2 > n:
                break
            seg_len = struct.unpack('>H', data[i : i + 2])[0]
            if seg_len < 2:
                break
            i += seg_len

    return None


def _build_16_9_filters(mode: str) -> Tuple[str, ...]:
    if mode == 'crop':
        # Smart slightly top-weighted 16:9 crop (y = 0.35) to avoid cutting off heads
        return (
            'scale=1280:720:force_original_aspect_ratio=increase:flags=lanczos,'
            'crop=1280:720:(iw-1280)/2:(ih-720)*0.35,'
            'format=yuvj420p',
        )
    # Default 'blur': LGPL-safe filters only (avoids GPL-only 'eq' missing in Windows blrec ffmpeg).
    # Primary dims blurred background with lutrgb; fallback uses pure gblur if lutrgb is unavailable.
    return (
        '[0:v]split=2[bg][fg];'
        '[bg]scale=1280:720:force_original_aspect_ratio=increase:flags=lanczos,'
        "crop=1280:720,gblur=sigma=28,lutrgb=r='val*0.88':g='val*0.88':b='val*0.88'[bg2];"
        '[fg]scale=1280:720:force_original_aspect_ratio=decrease:flags=lanczos[fg2];'
        '[bg2][fg2]overlay=(W-w)/2:(H-h)/2,format=yuvj420p',
        '[0:v]split=2[bg][fg];'
        '[bg]scale=1280:720:force_original_aspect_ratio=increase:flags=lanczos,'
        'crop=1280:720,gblur=sigma=28[bg2];'
        '[fg]scale=1280:720:force_original_aspect_ratio=decrease:flags=lanczos[fg2];'
        '[bg2][fg2]overlay=(W-w)/2:(H-h)/2,format=yuvj420p',
    )


async def _run_ffmpeg_filter(ffmpeg: str, data: bytes, vf: str) -> Tuple[Optional[bytes], str]:
    cmd = [
        ffmpeg,
        '-hide_banner',
        '-loglevel',
        'error',
        '-f',
        'image2pipe',
        '-i',
        'pipe:0',
        '-filter_complex' if '[0:v]' in vf else '-vf',
        vf,
        '-frames:v',
        '1',
        '-f',
        'image2pipe',
        '-vcodec',
        'mjpeg',
        '-q:v',
        '2',
        'pipe:1',
    ]
    proc = await asyncio.create_subprocess_exec(
        *cmd,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    try:
        stdout, stderr = await asyncio.wait_for(proc.communicate(input=data), timeout=10.0)
    except asyncio.TimeoutError:
        if proc.returncode is None:
            with suppress(ProcessLookupError, OSError):
                proc.kill()
            with suppress(Exception):
                await proc.wait()
        return None, 'ffmpeg timeout'
    except BaseException:
        if proc.returncode is None:
            with suppress(ProcessLookupError, OSError):
                proc.kill()
            with suppress(Exception):
                await proc.wait()
        raise
    if proc.returncode == 0 and stdout and parse_image_size(stdout) == (1280, 720):
        return stdout, ''
    err_msg = f'rc={proc.returncode}: {stderr.decode("utf-8", errors="replace").strip()[:200]}'
    return None, err_msg


async def convert_cover_to_16_9(
    data: bytes,
    *,
    mode: Optional[str] = None,
    ffmpeg_bin: Optional[str] = None,
) -> Tuple[bytes, bool]:
    """Convert non-16:9 cover images (e.g. Bilibili 720x540 4:3) to 1280x720 16:9 JPEG.

    Returns (output_bytes, was_converted). Already-16:9 images are returned untouched.
    """
    active_mode = mode if mode is not None else _get_cover_16_9_mode()
    if active_mode == 'off':
        return data, False

    dims = parse_image_size(data)
    if dims is None:
        return data, False

    w, h = dims
    ratio = w / h
    # Already ~16:9 (1.78): keep untouched with zero recompression
    if 1.65 <= ratio <= 1.90:
        return data, False

    ffmpeg = ffmpeg_bin or shutil.which('ffmpeg')
    if not ffmpeg:
        logger.debug('ffmpeg not found in PATH; saving original cover without 16:9 conversion')
        return data, False

    last_err = ''
    for idx, vf in enumerate(_build_16_9_filters(active_mode)):
        try:
            out, err_msg = await _run_ffmpeg_filter(ffmpeg, data, vf)
            if out is not None:
                if idx > 0:
                    logger.debug(f'Cover 16:9 conversion succeeded on fallback filter #{idx + 1}')
                return out, True
            last_err = err_msg
        except Exception as e:
            last_err = repr(e)

    logger.warning(f'Cover 16:9 conversion failed ({last_err}), falling back to original')
    return data, False


class CoverDownloaderEventListener(EventListener):
    async def on_cover_image_downloaded(self, path: str) -> None: ...


class CoverSaveStrategy(Enum):
    DEFAULT = 'default'
    DEDUP = 'dedup'

    def __str__(self) -> str:
        return self.value

    # workaround for value serialization
    def __repr__(self) -> str:
        return str(self)


class CoverDownloader(
    EventEmitter[CoverDownloaderEventListener],
    StreamRecorderEventListener,
    SwitchableMixin,
):
    def __init__(
        self,
        live: Live,
        stream_recorder: StreamRecorder,
        *,
        save_cover: bool = False,
        cover_save_strategy: CoverSaveStrategy = CoverSaveStrategy.DEFAULT,
    ) -> None:
        super().__init__()
        self._logger_context = {'room_id': live.room_id}
        self._logger = logger.bind(**self._logger_context)
        self._live = live
        self._stream_recorder = stream_recorder
        self._lock: asyncio.Lock = asyncio.Lock()
        self._sha1_set: Set[str] = set()
        self.save_cover = save_cover
        self.cover_save_strategy = cover_save_strategy

    def _do_enable(self) -> None:
        self._sha1_set.clear()
        self._stream_recorder.add_listener(self)
        self._logger.debug('Enabled cover downloader')

    def _do_disable(self) -> None:
        self._stream_recorder.remove_listener(self)
        self._logger.debug('Disabled cover downloader')

    _MIN_VIDEO_SIZE_BYTES: int = 65536

    async def on_video_file_completed(self, video_path: str) -> None:
        async with self._lock:
            if not self.save_cover:
                return
            try:
                if (
                    os.path.isfile(video_path)
                    and os.path.getsize(video_path) < self._MIN_VIDEO_SIZE_BYTES
                ):
                    self._logger.debug(
                        f'Skipping cover download for tiny/empty video file: {video_path}'
                    )
                    return
            except OSError:
                pass
            await self._save_cover(video_path)

    async def _save_cover(self, video_path: str) -> None:
        try:
            await self._live.update_room_info()
            cover_url = self._live.room_info.cover
            raw_data = await self._fetch_cover(cover_url)
            sha1 = sha1sum(raw_data)
            if (
                self.cover_save_strategy == CoverSaveStrategy.DEDUP
                and sha1 in self._sha1_set
            ):
                return

            raw_ext = cover_url.split('?', 1)[0].rsplit('.', 1)[-1].lower()
            if raw_ext not in ('jpg', 'jpeg', 'png', 'webp'):
                raw_ext = 'jpg'

            dims_before = parse_image_size(raw_data)
            final_data, converted = await convert_cover_to_16_9(raw_data)
            final_ext = 'jpg' if converted else raw_ext
            path = cover_path(video_path, ext=final_ext)
            await self._save_file(path, final_data)

            if converted:
                self._logger.info(
                    f'Converted cover {dims_before} -> 1280x720 (16:9, mode={_get_cover_16_9_mode()}): {path}'
                )
                if _keep_original_cover():
                    stem, _ = os.path.splitext(path)
                    await self._save_file(f'{stem}_orig.{raw_ext}', raw_data)

            self._sha1_set.add(sha1)
        except Exception as e:
            self._logger.error(f'Failed to save cover image: {repr(e)}')
            submit_exception(e)
        else:
            self._logger.info(f'Saved cover image: {path}')
            await self._emit('cover_image_downloaded', path)

    @retry(reraise=True, wait=wait_fixed(1), stop=stop_after_attempt(3))
    async def _fetch_cover(self, url: str) -> bytes:
        async with aiohttp.ClientSession(
            connector=connector,
            connector_owner=False,
            raise_for_status=True,
            trust_env=True,
            timeout=timeout,
        ) as session:
            async with session.get(url) as response:
                return await response.read()

    async def _save_file(self, path: str, data: bytes) -> None:
        async with aiofiles.open(path, 'wb') as file:
            await file.write(data)
