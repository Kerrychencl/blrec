from __future__ import annotations

import os
import re
import threading
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import datetime
from typing import Optional

import m3u8
import requests
import urllib3
from loguru import logger
from reactivex import Observable, abc
from reactivex.disposable import CompositeDisposable, Disposable, SerialDisposable
from tenacity import retry, retry_if_exception_type, stop_after_delay, wait_exponential

from blrec.bili.live import Live
from blrec.core import operators as core_ops
from blrec.utils.mixins import SupportDebugMixin

from ..cdn_pool import (
    MultiCDNHostPool,
    SharedCDNPool,
    get_thread_session,
    hostname_of,
    is_multi_cdn_enabled,
)

__all__ = ('PlaylistFetcher',)

_URL_QUERY_RE = re.compile(r'(https?://[^\s\'"\)]+?)\?[^\s\'"\)]+')


def _compact_url(url: str) -> str:
    return url.split('?', 1)[0]


def _compact_exc(exc: Exception) -> str:
    return _URL_QUERY_RE.sub(r'\1?<...>', repr(exc))


def _playlist_hedge_delay_sec() -> float:
    raw = os.environ.get('BLREC_PLAYLIST_HEDGE_MS', '').strip()
    if raw:
        try:
            ms = int(raw)
        except Exception:
            ms = 800
    else:
        try:
            seg_ms = int(os.environ.get('BLREC_HLS_HEDGE_MS', '700').strip())
        except Exception:
            seg_ms = 700
        ms = max(700, seg_ms)
    return max(200, min(5000, ms)) / 1000.0


class PlaylistFetcher(SupportDebugMixin):
    def __init__(
        self,
        live: Live,
        session: requests.Session,
        stream_url_resolver: Optional[core_ops.StreamURLResolver] = None,
        cdn_pool: Optional[SharedCDNPool] = None,
    ) -> None:
        super().__init__()
        self._init_for_debug(live.room_id)
        self._live = live
        self._session = session
        self._stream_url_resolver = stream_url_resolver
        self._cdn_pool = cdn_pool or SharedCDNPool()

    def __call__(self, source: Observable[str]) -> Observable[m3u8.M3U8]:
        return self._fetch(source)

    def _fetch(self, source: Observable[str]) -> Observable[m3u8.M3U8]:
        def subscribe(
            observer: abc.ObserverBase[m3u8.M3U8],
            scheduler: Optional[abc.SchedulerBase] = None,
        ) -> abc.DisposableBase:
            if self._debug:
                path = '{}/playlist-{}-{}.m3u8'.format(
                    self._debug_dir,
                    self._live.room_id,
                    datetime.now().strftime('%Y-%m-%d-%H%M%S-%f'),
                )
                playlist_debug_file = open(path, 'wt', encoding='utf-8')

            stop_event = threading.Event()
            subscription = SerialDisposable()
            # 8 workers gives ample headroom over the 1s poll interval and (1.5, 2.0)s timeout
            # so slow losing primaries never starve subsequent hedge requests.
            hedge_pool = ThreadPoolExecutor(
                max_workers=8,
                thread_name_prefix=f'PlHedge-{self._live.room_id}',
            )
            hedge_delay_sec = _playlist_hedge_delay_sec()

            def on_next(url: str) -> None:
                logger.info(f'Fetching playlist... {_compact_url(url)}')
                active_url = url
                last_host = hostname_of(url)

                while not stop_event.is_set():
                    try:
                        content, used_url, preferred_url = (
                            self._fetch_playlist_with_fallback(
                                active_url,
                                hedge_pool=hedge_pool,
                                hedge_delay_sec=hedge_delay_sec,
                                stop_event=stop_event,
                            )
                        )
                        if stop_event.is_set():
                            break
                        preferred_host = hostname_of(preferred_url)
                        if preferred_host and preferred_host != last_host:
                            logger.debug(
                                'PlaylistFetcher switched sticky CDN host: '
                                f'{last_host} -> {preferred_host}'
                            )
                            last_host = preferred_host
                        # Keep sticky primary unless the pool genuinely promoted a new host
                        active_url = preferred_url
                    except Exception as e:
                        if stop_event.is_set():
                            break
                        # 404s are logged and deduplicated by RequestExceptionHandler; keep DEBUG here
                        if (
                            isinstance(e, requests.HTTPError)
                            and e.response is not None
                            and e.response.status_code == 404
                        ):
                            logger.debug(f'Failed to fetch playlist: {_compact_exc(e)}')
                        else:
                            logger.warning(f'Failed to fetch playlist: {_compact_exc(e)}')
                        observer.on_error(e)
                        break
                    else:
                        if self._debug:
                            playlist_debug_file.write(content + '\n')
                        # Resolve relative segment URIs against the host that actually served this playlist
                        playlist = m3u8.loads(content, uri=used_url)
                        if playlist.is_variant:
                            next_url = self._get_best_quality_url(playlist)
                            logger.debug('Playlist changed to variant playlist')
                            on_next(next_url)
                            break
                        else:
                            observer.on_next(playlist)
                            if stop_event.wait(timeout=1.0):
                                break

            def dispose() -> None:
                stop_event.set()
                hedge_pool.shutdown(wait=False, cancel_futures=True)
                if self._debug:
                    playlist_debug_file.close()

            subscription.disposable = source.subscribe(
                on_next, observer.on_error, observer.on_completed, scheduler=scheduler
            )

            # Signal stop_event BEFORE disposing upstream so any sleeping/waiting loop exits immediately
            return CompositeDisposable(Disposable(dispose), subscription)

        return Observable(subscribe)

    def _get_best_quality_url(self, playlist: m3u8.M3U8) -> str:
        sorted_playlists = sorted(
            playlist.playlists, key=lambda p: p.stream_info.bandwidth
        )
        return sorted_playlists[-1].absolute_uri

    def _fetch_playlist_from_host(
        self,
        pool: MultiCDNHostPool,
        host: str,
        active_url: str,
    ) -> tuple[str, str]:
        cand_url = pool.get_playlist_url(host, active_url)
        session = get_thread_session()
        t0 = time.monotonic()
        status_code: Optional[int] = None
        try:
            with session.get(
                cand_url, headers=self._live.headers, timeout=(1.5, 2.0)
            ) as response:
                status_code = response.status_code
                response.raise_for_status()
                response.encoding = 'utf-8'
                text = response.text
            fb_ms = (time.monotonic() - t0) * 1000.0
            pool.success(host, fb_ms=fb_ms, bps=0.0)
            return text, cand_url
        except Exception as e:
            if (
                status_code is None
                and isinstance(e, requests.HTTPError)
                and e.response is not None
            ):
                status_code = e.response.status_code
            pool.failure(host, received_bytes=0, status_code=status_code)
            logger.debug(f'Playlist fetch failed on {host}: {_compact_exc(e)}')
            raise

    def _fetch_playlist_with_fallback(
        self,
        active_url: str,
        *,
        hedge_pool: Optional[ThreadPoolExecutor] = None,
        hedge_delay_sec: Optional[float] = None,
        stop_event: Optional[threading.Event] = None,
    ) -> tuple[str, str, str]:
        if stop_event is not None and stop_event.is_set():
            raise RuntimeError('PlaylistFetcher disposed')

        if not is_multi_cdn_enabled():
            return self._fetch_playlist(active_url), active_url, active_url

        delay = (
            hedge_delay_sec
            if hedge_delay_sec is not None
            else _playlist_hedge_delay_sec()
        )
        candidate_urls = (
            self._stream_url_resolver.candidate_urls
            if self._stream_url_resolver is not None
            else ()
        )
        # Only use API-returned signed playlist URLs for .m3u8; unsigned KNOWN_FMP4_HOSTS
        # return HTTP 403 on playlists even when they work for .m4s segments.
        pool = self._cdn_pool.get_pool(
            active_url,
            candidate_urls,
            include_known_fmp4=False,
        )
        hosts = pool.pick_all_with_sticky(hostname_of(active_url))
        if len(hosts) <= 1:
            return self._fetch_playlist(active_url), active_url, active_url

        # Sticky preferred primary decided by health/latency hysteresis (prevents ping-pong)
        sticky_primary_url = pool.get_playlist_url(hosts[0], active_url)
        last_exc: Optional[Exception] = None

        for round_idx in range(3):
            if stop_event is not None and stop_event.is_set():
                raise RuntimeError('PlaylistFetcher disposed')

            if round_idx > 0:
                # If all hosts returned 404 (stream ended or stale URL), fail fast so
                # StreamURLResolver can refresh the stream URL immediately.
                if (
                    isinstance(last_exc, requests.HTTPError)
                    and last_exc.response is not None
                    and last_exc.response.status_code == 404
                ):
                    break
                if stop_event is not None:
                    if stop_event.wait(timeout=0.25):
                        raise RuntimeError('PlaylistFetcher disposed')
                else:
                    time.sleep(0.25)
                hosts = pool.pick_all()
                round_delay = min(0.2, delay)
            else:
                round_delay = delay

            remaining_hosts = hosts

            if hedge_pool is not None and len(hosts) >= 2:
                primary, secondary = hosts[0], hosts[1]
                remaining_hosts = hosts[2:]
                try:
                    fut0 = hedge_pool.submit(
                        self._fetch_playlist_from_host, pool, primary, active_url
                    )
                except RuntimeError:
                    raise RuntimeError('PlaylistFetcher disposed')

                done, _ = wait({fut0}, timeout=round_delay)
                primary_failed = False
                if fut0 in done:
                    try:
                        text, used_url = fut0.result()
                        return text, used_url, sticky_primary_url
                    except Exception as e:
                        last_exc = e
                        primary_failed = True
                        pending = set()
                else:
                    pending = {fut0}

                if stop_event is not None and stop_event.is_set():
                    raise RuntimeError('PlaylistFetcher disposed')

                try:
                    fut1 = hedge_pool.submit(
                        self._fetch_playlist_from_host, pool, secondary, active_url
                    )
                except RuntimeError:
                    raise RuntimeError('PlaylistFetcher disposed')

                pending.add(fut1)
                while pending:
                    done, pending = wait(pending, return_when=FIRST_COMPLETED)
                    for fut in done:
                        try:
                            text, used_url = fut.result()
                            if fut is fut1 and fut0 not in done:
                                logger.debug(
                                    f'PlaylistFetcher hedge won: {primary} -> {secondary}'
                                )
                            # Only switch sticky primary if primary actually failed;
                            # a single hedge win on a momentary >delay jitter keeps sticky_primary_url.
                            next_preferred = (
                                used_url if (primary_failed or round_idx > 0) else sticky_primary_url
                            )
                            return text, used_url, next_preferred
                        except Exception as e:
                            last_exc = e

            for host in remaining_hosts:
                if stop_event is not None and stop_event.is_set():
                    raise RuntimeError('PlaylistFetcher disposed')
                try:
                    text, used_url = self._fetch_playlist_from_host(
                        pool, host, active_url
                    )
                    return text, used_url, used_url
                except Exception as e:
                    last_exc = e

        if last_exc is not None:
            raise last_exc
        raise RuntimeError('Failed to fetch playlist from all candidate hosts')

    @retry(
        reraise=True,
        retry=retry_if_exception_type(
            (
                requests.exceptions.Timeout,
                urllib3.exceptions.TimeoutError,
                urllib3.exceptions.ProtocolError,
            )
        ),
        wait=wait_exponential(multiplier=0.1, max=1),
        stop=stop_after_delay(8),
    )
    def _fetch_playlist(self, url: str) -> str:
        try:
            with self._session.get(url, headers=self._live.headers, timeout=3) as response:
                response.raise_for_status()
                response.encoding = 'utf-8'
                return response.text
        except Exception as e:
            logger.debug(f'Failed to fetch playlist: {repr(e)}')
            raise
