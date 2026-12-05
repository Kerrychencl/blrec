from __future__ import annotations

import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Final, List, Optional, Tuple
from urllib.parse import parse_qs, urlparse, urlsplit, urlunsplit

import requests
from loguru import logger
from reactivex import Observable, abc
from reactivex import operators as ops
from reactivex.disposable import CompositeDisposable, Disposable, SerialDisposable

from blrec.bili.exceptions import (
    LiveRoomEncrypted,
    LiveRoomHidden,
    LiveRoomLocked,
    NoAlternativeStreamAvailable,
    NoStreamAvailable,
    NoStreamCodecAvailable,
    NoStreamFormatAvailable,
    NoStreamQualityAvailable,
)
from blrec.bili.live import Live
from blrec.bili.live_monitor import LiveMonitor
from blrec.utils import operators as utils_ops
from blrec.utils.mixins import AsyncCooperationMixin

from ..stream_param_holder import StreamParamHolder, StreamParams

__all__ = ('StreamURLResolver',)


class StreamURLResolver(AsyncCooperationMixin):
    _MAX_ATTEMPTS_FOR_NO_STREAM: Final[int] = 5
    _FAIL_BACKOFF_STEPS: Final[Tuple[float, ...]] = (1.0, 1.0, 1.0, 2.0, 3.0, 5.0, 8.0, 10.0)

    def __init__(
        self,
        live: Live,
        session: requests.Session,
        live_monitor: LiveMonitor,
        stream_param_holder: StreamParamHolder,
    ) -> None:
        super().__init__()
        self._live = live
        self._session = session
        self._live_monitor = live_monitor
        self._stream_param_holder = stream_param_holder
        self._stream_url: str = ''
        self._stream_host: str = ''
        self._candidate_urls: List[str] = []
        self._stream_params: Optional[StreamParams] = None
        self._attempts_for_no_stream: int = 0
        self._consecutive_fail_count: int = 0
        self._last_fail_sig: str = ''
        self._stop_event = threading.Event()
        self._last_logged_stream_key: str = ''
        self._last_logged_at: float = 0.0

    @property
    def stream_url(self) -> str:
        return self._stream_url

    @property
    def stream_host(self) -> str:
        return self._stream_host

    @property
    def candidate_urls(self) -> List[str]:
        return list(self._candidate_urls)

    @property
    def use_alternative_stream(self) -> bool:
        return self._stream_param_holder.use_alternative_stream

    @use_alternative_stream.setter
    def use_alternative_stream(self, value: bool) -> None:
        self._stream_param_holder.use_alternative_stream = value

    def reset(self) -> None:
        self._stream_url = ''
        self._stream_host = ''
        self._candidate_urls = []
        self._stream_params = None
        self._attempts_for_no_stream = 0
        self._consecutive_fail_count = 0
        self._last_fail_sig = ''

    def rotate_routes(self) -> None:
        self.use_alternative_stream = not self.use_alternative_stream

    def mark_hevc_404(self, cooldown_sec: float = 900.0, stream_key: str = '') -> None:
        self._live.mark_hevc_404(cooldown_sec=cooldown_sec, stream_key=stream_key)

    def is_room_living(self) -> bool:
        try:
            if not self._live.is_living():
                return False
            from blrec.bili.models import LiveStatus

            status = self._call_coroutine(self._live.get_live_status())
            return status == LiveStatus.LIVE
        except Exception:
            return True

    def __call__(self, source: Observable[StreamParams]) -> Observable[str]:
        self.reset()
        return self._solve(source).pipe(  # type: ignore
            ops.do_action(on_error=self._before_retry),
            utils_ops.retry(delay=1, should_retry=self._should_retry),
        )

    def _solve(self, source: Observable[StreamParams]) -> Observable[str]:
        def subscribe(
            observer: abc.ObserverBase[str],
            scheduler: Optional[abc.SchedulerBase] = None,
        ) -> abc.DisposableBase:
            self._stop_event.clear()
            subscription = SerialDisposable()

            def on_next(params: StreamParams) -> None:
                if self._can_resue_url(params):
                    observer.on_next(self._stream_url)
                    return

                try:
                    now = time.monotonic()
                    is_repeat_retry = (
                        self._consecutive_fail_count >= 1
                        or (
                            bool(self._last_logged_stream_key)
                            and (now - self._last_logged_at) < 30.0
                        )
                    )
                    log_fn = logger.debug if is_repeat_retry else logger.info
                    log_fn(
                        f'Getting the live stream url... '
                        f'qn: {params.quality_number}, '
                        f'format: {params.stream_format}, '
                        f'api platform: {params.api_platform}, '
                        f'use alternative stream: {params.use_alternative_stream}'
                    )
                    urls = self._call_coroutine(
                        self._live.get_live_stream_urls(
                            params.quality_number,
                            api_platform=params.api_platform,
                            stream_format=params.stream_format,
                        )
                    )
                    if not params.use_alternative_stream:
                        url = urls[0]
                    else:
                        try:
                            url = urls[1]
                        except IndexError:
                            raise NoAlternativeStreamAvailable(
                                params.stream_format, 'avc', params.quality_number
                            )
                except Exception as e:
                    sig = f'{type(e).__name__}:{e}'
                    self._last_fail_sig = sig
                    if isinstance(e, NoAlternativeStreamAvailable):
                        logger.debug(f'Failed to get live stream url: {repr(e)}')
                    else:
                        if self._should_retry(e):
                            self._consecutive_fail_count += 1
                        if (
                            not self._should_retry(e)
                            or self._consecutive_fail_count in (1, 5)
                            or self._consecutive_fail_count % 10 == 0
                        ):
                            logger.warning(
                                f'Failed to get live stream url: {repr(e)} '
                                f'(x{self._consecutive_fail_count})'
                            )
                        else:
                            logger.debug(
                                f'Failed to get live stream url: {repr(e)} '
                                f'(x{self._consecutive_fail_count})'
                            )
                    observer.on_error(e)
                else:
                    self._consecutive_fail_count = 0
                    self._last_fail_sig = ''
                    url, urls = self._try_upgrade_bluray_url(url, urls, params)
                    stream_key = self._stream_name_key(url)
                    now = time.monotonic()
                    same_as_recent = (
                        stream_key == self._last_logged_stream_key
                        and (now - self._last_logged_at) < 30.0
                    )
                    self._last_logged_stream_key = stream_key
                    self._last_logged_at = now
                    log_got = logger.debug if same_as_recent else logger.info
                    log_got(
                        f"Got live stream url: '{self._compact_url(url)}' ({len(urls)} candidates)"
                    )
                    self._candidate_urls = list(urls)
                    self._stream_url = url
                    self._stream_host = urlparse(url).hostname or ''
                    self._stream_params = params
                    self._attempts_for_no_stream = 0
                    observer.on_next(url)

            def dispose() -> None:
                self._stop_event.set()

            subscription.disposable = source.subscribe(
                on_next, observer.on_error, observer.on_completed, scheduler=scheduler
            )
            return CompositeDisposable(subscription, Disposable(dispose))

        return Observable(subscribe)

    @staticmethod
    def _stream_name_key(url: str) -> str:
        path = urlsplit(url).path
        parts = [p for p in path.split('/') if p]
        if len(parts) >= 2 and parts[-1].endswith('.m3u8'):
            return parts[-2]
        return parts[-1] if parts else path

    @staticmethod
    def _compact_url(url: str) -> str:
        parts = urlsplit(url)
        base = urlunsplit((parts.scheme, parts.netloc, parts.path, '', ''))
        qs = parse_qs(parts.query)
        tags = []
        if 'suffix' in qs:
            tags.append(f"suffix={qs['suffix'][0]}")
        if 'origin_bitrate' in qs:
            tags.append(f"br={qs['origin_bitrate'][0]}k")
        return f"{base} [{', '.join(tags)}]" if tags else base

    @staticmethod
    def _strip_bluray_suffix(url: str) -> Optional[str]:
        parts = urlsplit(url)
        new_path, count = re.subn(r'_bluray(?=/|\.)', '', parts.path)
        if count <= 0:
            return None
        return urlunsplit((parts.scheme, parts.netloc, new_path, parts.query, parts.fragment))

    def _probe_raw_url(self, raw_url: str, stream_format: str) -> bool:
        try:
            with self._session.get(
                raw_url,
                stream=True,
                headers=self._live.headers,
                timeout=(1.5, 2.0),
            ) as resp:
                resp.raise_for_status()
                if stream_format == 'fmp4':
                    resp.encoding = 'utf-8'
                    if '#EXTM3U' not in resp.text:
                        return False
            return True
        except Exception as e:
            logger.debug(f'Raw stream probe failed for {self._compact_url(raw_url)}: {repr(e)}')
            return False

    def _try_upgrade_bluray_url(
        self, url: str, candidate_urls: List[str], params: StreamParams
    ) -> Tuple[str, List[str]]:
        # Disabled by default: Bilibili signs the URL path (including _bluray) in `sign`,
        # so stripping _bluray yields HTTP 403. Set BLREC_TRY_RAW_STREAM=1 to re-enable.
        enabled = os.environ.get('BLREC_TRY_RAW_STREAM', '0').strip().lower()
        if enabled not in ('1', 'true', 'on', 'yes'):
            return url, candidate_urls
        if params.quality_number != 10000:
            return url, candidate_urls

        raw_url = self._strip_bluray_suffix(url)
        if not raw_url:
            return url, candidate_urls

        if not self._probe_raw_url(raw_url, params.stream_format):
            logger.debug('Raw stream probe failed on primary, keeping _bluray stream')
            return url, candidate_urls

        logger.info(f"Upgraded _bluray stream to raw original stream: '{raw_url}'")

        # Verify each backup candidate before including its stripped raw URL so we never
        # populate PlaylistFetcher with un-synced backup CDNs that return 404.
        other_raws: List[str] = []
        for u in candidate_urls:
            if u == url:
                continue
            cand_raw = self._strip_bluray_suffix(u)
            if cand_raw and cand_raw != raw_url and cand_raw not in other_raws:
                other_raws.append(cand_raw)

        upgraded_candidates: List[str] = [raw_url]
        if other_raws:
            with ThreadPoolExecutor(
                max_workers=min(4, len(other_raws)),
                thread_name_prefix='RawProbe',
            ) as ex:
                results = list(
                    ex.map(
                        lambda u: (u, self._probe_raw_url(u, params.stream_format)),
                        other_raws,
                    )
                )
            for cand_raw, ok in results:
                if ok:
                    upgraded_candidates.append(cand_raw)

        return raw_url, upgraded_candidates

    def _can_resue_url(self, params: StreamParams) -> bool:
        if params == self._stream_params and self._stream_url:
            try:
                with self._session.get(
                    self._stream_url, stream=True, headers=self._live.headers, timeout=3
                ) as response:
                    response.raise_for_status()
            except Exception:
                return False
            else:
                return True
        else:
            return False

    def _should_retry(self, exc: Exception) -> bool:
        if isinstance(
            exc,
            (
                NoStreamAvailable,
                NoStreamCodecAvailable,
                NoStreamFormatAvailable,
                NoStreamQualityAvailable,
                NoAlternativeStreamAvailable,
            ),
        ):
            return True
        else:
            return False

    def _handle_no_stream_backoff(self) -> None:
        self._attempts_for_no_stream += 1
        if self._attempts_for_no_stream >= self._MAX_ATTEMPTS_FOR_NO_STREAM:
            self._run_coroutine(self._live_monitor.check_live_status())
            self._attempts_for_no_stream = 0
        idx = min(max(self._consecutive_fail_count - 1, 0), len(self._FAIL_BACKOFF_STEPS) - 1)
        target_delay = self._FAIL_BACKOFF_STEPS[idx]
        extra_wait = max(0.0, target_delay - 1.0)
        if extra_wait > 0.0:
            self._stop_event.wait(timeout=extra_wait)

    def _before_retry(self, exc: Exception) -> None:
        try:
            raise exc
        except (NoStreamAvailable, NoStreamCodecAvailable, NoStreamFormatAvailable):
            self._handle_no_stream_backoff()
        except NoStreamQualityAvailable:
            qn = self._stream_param_holder.quality_number
            if qn == 10000:
                logger.debug(
                    f'The original stream quality (10000) is not available '
                    f'(x{self._consecutive_fail_count})'
                )
                self._handle_no_stream_backoff()
            else:
                logger.info(
                    f'The specified stream quality ({qn}) is not available, '
                    'will using the original stream quality (10000) instead.'
                )
                self._stream_param_holder.fall_back_quality()
        except NoAlternativeStreamAvailable:
            logger.debug(
                'No alternative stream url available, '
                'will using the primary stream url instead.'
            )
            self._stream_param_holder.use_alternative_stream = False
            # self._stream_param_holder.rotate_api_platform()  # XXX: use web api only
        except LiveRoomHidden:
            pass
        except LiveRoomLocked:
            pass
        except LiveRoomEncrypted:
            pass
        except Exception:
            pass
