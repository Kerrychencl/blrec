from __future__ import annotations

import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from typing import Any, Dict, List, Optional, Tuple, Union
from urllib.parse import urlsplit

import attr
import m3u8
import requests
import urllib3
from loguru import logger
from reactivex import Observable, abc
from reactivex import operators as ops
from reactivex.disposable import CompositeDisposable, Disposable, SerialDisposable
from tenacity import (
    retry,
    retry_all,
    retry_if_exception_type,
    retry_if_not_exception_type,
    stop_after_delay,
    wait_exponential,
)

from blrec.bili.live import Live
from blrec.core import operators as core_ops
from blrec.exception.helpers import format_exception
from blrec.utils import operators as utils_ops
from blrec.utils.hash import cksum

from ..cdn_pool import (
    MultiCDNHostPool,
    SharedCDNPool,
    get_thread_session,
    hostname_of,
    is_multi_cdn_enabled,
    swap_host,
)
from ..exceptions import FetchSegmentError, SegmentDataCorrupted

__all__ = ('SegmentFetcher', 'InitSectionData', 'SegmentData')


def _env_int(name: str, default: int, min_val: int, max_val: int) -> int:
    try:
        val = int(os.environ.get(name, str(default)).strip())
    except Exception:
        return default
    return max(min_val, min(max_val, val))


def _init_section_key(
    init_section: Optional[Any],
) -> Optional[Tuple[str, Optional[str]]]:
    """Compare init sections by URI path/filename and byterange, ignoring CDN host."""
    if init_section is None:
        return None
    abs_uri = (
        getattr(init_section, 'absolute_uri', None)
        or getattr(init_section, 'uri', '')
        or ''
    )
    path = urlsplit(abs_uri).path if abs_uri else ''
    return (path or abs_uri, getattr(init_section, 'byterange', None))


@attr.s(auto_attribs=True, slots=True, frozen=True)
class InitSectionData:
    segment: m3u8.Segment
    payload: bytes
    offset: int = 0

    def __len__(self) -> int:
        return len(self.payload)


@attr.s(auto_attribs=True, slots=True, frozen=True)
class SegmentData:
    segment: m3u8.Segment
    payload: bytes
    offset: int = 0

    def __len__(self) -> int:
        return len(self.payload)


class SegmentFetcher:
    def __init__(
        self,
        live: Live,
        session: requests.Session,
        stream_url_resolver: core_ops.StreamURLResolver,
        cdn_pool: Optional[SharedCDNPool] = None,
    ) -> None:
        self._live = live
        self._session = session
        self._stream_url_resolver = stream_url_resolver
        self._cdn_pool = cdn_pool or SharedCDNPool()
        self._sticky_lock = threading.Lock()
        self._sticky_host: Optional[str] = None

    def __call__(
        self, source: Observable[m3u8.Segment]
    ) -> Observable[Union[InitSectionData, SegmentData]]:
        return self._fetch(source).pipe(  # type: ignore
            ops.do_action(on_error=self._before_retry),
            utils_ops.retry(should_retry=self._should_retry),
        )

    def _fetch(
        self, source: Observable[m3u8.Segment]
    ) -> Observable[Union[InitSectionData, SegmentData]]:
        if not is_multi_cdn_enabled():
            return self._fetch_single_threaded(source)
        return self._fetch_multi_cdn(source)

    def _fetch_single_threaded(
        self, source: Observable[m3u8.Segment]
    ) -> Observable[Union[InitSectionData, SegmentData]]:
        def subscribe(
            observer: abc.ObserverBase[Union[InitSectionData, SegmentData]],
            scheduler: Optional[abc.SchedulerBase] = None,
        ) -> abc.DisposableBase:
            disposed = False
            subscription = SerialDisposable()

            attempts: int = 0
            last_segment: Optional[m3u8.Segment] = None

            def on_next(seg: m3u8.Segment) -> None:
                nonlocal attempts, last_segment
                url: str = ''

                try:
                    if hasattr(seg, 'init_section') and (
                        (
                            last_segment is None
                            or seg.init_section != last_segment.init_section
                        )
                    ):
                        url = seg.init_section.absolute_uri
                        data = self._fetch_segment(url)
                        while True:
                            time.sleep(1)
                            if (_data := self._fetch_segment(url)) == data:
                                logger.debug(
                                    'Init section checked: '
                                    f'crc32 of previous data: {cksum(data)}, '
                                    f'crc32 of current data: {cksum(_data)}, '
                                    f'init section url: {url}'
                                )
                                break
                            else:
                                logger.debug(
                                    'Init section corrupted: '
                                    f'crc32 of previous data: {cksum(data)}, '
                                    f'crc32 of current data: {cksum(_data)}, '
                                    f'init section url: {url}'
                                )
                                data = _data
                        observer.on_next(InitSectionData(segment=seg, payload=data))
                    last_segment = seg

                    url = seg.absolute_uri
                    hex_size, crc32, *_ = seg.title.split('|')
                    size = int(hex_size, 16)
                    for _ in range(3):
                        data = self._fetch_segment(url)
                        if len(data) != size:
                            logger.debug(
                                'Segment data incomplete: '
                                f'size expected: {size}, '
                                f'size fetched: {len(data)}, '
                                f'segment url: {url}'
                            )
                            continue
                        crc32_of_data = cksum(data)
                        if crc32_of_data != crc32:
                            logger.debug(
                                'Segment data corrupted: '
                                f'correct crc32: {crc32}, '
                                f'crc32 of segment data: {crc32_of_data}, '
                                f'segment url: {url}'
                            )
                            continue
                        break
                    else:
                        raise SegmentDataCorrupted(url)
                except Exception as exc:
                    logger.warning(
                        'Failed to fetch segment: {}\n{}', url, format_exception(exc)
                    )
                    attempts += 1
                    if attempts > 3:
                        attempts = 0
                        observer.on_error(FetchSegmentError(exc))
                else:
                    observer.on_next(SegmentData(segment=seg, payload=data))
                    attempts = 0

            def dispose() -> None:
                nonlocal disposed
                nonlocal last_segment
                disposed = True
                last_segment = None

            subscription.disposable = source.subscribe(
                on_next, observer.on_error, observer.on_completed, scheduler=scheduler
            )

            return CompositeDisposable(subscription, Disposable(dispose))

        return Observable(subscribe)

    def _fetch_multi_cdn(
        self, source: Observable[m3u8.Segment]
    ) -> Observable[Union[InitSectionData, SegmentData]]:
        workers = _env_int('BLREC_HLS_WORKERS', 3, 1, 6)
        hedge_ms = _env_int('BLREC_HLS_HEDGE_MS', 500, 100, 5000)
        max_inflight = _env_int('BLREC_HLS_MAX_INFLIGHT', 6, 2, 16)
        hedge_delay_sec = hedge_ms / 1000.0

        def subscribe(
            observer: abc.ObserverBase[Union[InitSectionData, SegmentData]],
            scheduler: Optional[abc.SchedulerBase] = None,
        ) -> abc.DisposableBase:
            room_id = self._live.room_id
            stop_event = threading.Event()
            subscription = SerialDisposable()

            last_submitted_init: Optional[Any] = None
            inflight_sem = threading.BoundedSemaphore(max_inflight)

            cond = threading.Condition()
            next_submit_seq: int = 0
            next_emit_seq: int = 0
            upstream_completed: bool = False
            upstream_error: Optional[Exception] = None
            results: Dict[
                int,
                Tuple[
                    m3u8.Segment,
                    Optional[InitSectionData],
                    Optional[SegmentData],
                    Optional[Exception],
                    str,
                ],
            ] = {}

            worker_pool = ThreadPoolExecutor(
                max_workers=workers,
                thread_name_prefix=f'SegWorker-{room_id}',
            )
            # Generous I/O pool (4x workers) so hung losers waiting on socket timeouts
            # never starve primary or hedge requests for subsequent segments.
            hedge_pool = ThreadPoolExecutor(
                max_workers=workers * 4,
                thread_name_prefix=f'SegHedge-{room_id}',
            )

            def _ensure_pool_for(seg_url: str) -> MultiCDNHostPool:
                pool = self._cdn_pool.get_pool(
                    seg_url,
                    self._stream_url_resolver.candidate_urls,
                    include_known_fmp4=True,
                )
                pool.probe_candidates_async(
                    seg_url, self._live.headers, stop_event=stop_event
                )
                return pool

            def _download_worker(
                seq_id: int, seg: m3u8.Segment, need_init: bool
            ) -> None:
                init_item: Optional[InitSectionData] = None
                seg_item: Optional[SegmentData] = None
                err: Optional[Exception] = None
                last_url: str = ''

                with logger.contextualize(room_id=room_id):
                    try:
                        if stop_event.is_set():
                            return

                        pool = _ensure_pool_for(seg.absolute_uri)

                        if need_init and getattr(seg, 'init_section', None) is not None:
                            last_url = seg.init_section.absolute_uri
                            data = self._fetch_init_section_hedged(
                                pool,
                                last_url,
                                hedge_pool,
                                stop_event,
                                hedge_delay_sec=hedge_delay_sec,
                            )
                            init_item = InitSectionData(segment=seg, payload=data)

                        last_url = seg.absolute_uri
                        expected_size: Optional[int] = None
                        expected_crc32: Optional[str] = None
                        if seg.title and '|' in seg.title:
                            hex_size, crc32, *_ = seg.title.split('|')
                            expected_size = int(hex_size, 16)
                            expected_crc32 = crc32

                        seg_bytes = self._fetch_bytes_hedged(
                            pool,
                            last_url,
                            hedge_pool,
                            stop_event,
                            expected_size=expected_size,
                            expected_crc32=expected_crc32,
                            hedge_delay_sec=hedge_delay_sec,
                        )
                        seg_item = SegmentData(segment=seg, payload=seg_bytes)
                    except Exception as exc:
                        err = exc
                    finally:
                        with cond:
                            results[seq_id] = (seg, init_item, seg_item, err, last_url)
                            cond.notify_all()

            def _emitter_loop() -> None:
                nonlocal next_emit_seq
                attempts = 0
                emitted_init_section: Optional[Any] = None
                with logger.contextualize(room_id=room_id):
                    while True:
                        with cond:
                            while (
                                next_emit_seq not in results
                                and not stop_event.is_set()
                                and upstream_error is None
                                and not (
                                    upstream_completed
                                    and next_emit_seq >= next_submit_seq
                                )
                            ):
                                cond.wait(timeout=0.5)

                            if upstream_error is not None:
                                err_to_emit = upstream_error
                                stop_event.set()
                                observer.on_error(err_to_emit)
                                return

                            if stop_event.is_set():
                                return

                            if (
                                upstream_completed
                                and next_emit_seq >= next_submit_seq
                                and next_emit_seq not in results
                            ):
                                observer.on_completed()
                                return

                            seg, init_item, seg_item, err, last_url = results.pop(
                                next_emit_seq
                            )
                            next_emit_seq += 1

                        try:
                            inflight_sem.release()
                        except ValueError:
                            pass

                        if stop_event.is_set():
                            return

                        # Guarantee InitSectionData is never skipped if an earlier
                        # segment that carried need_init=True failed and was dropped.
                        seg_init = getattr(seg, 'init_section', None)
                        seg_init_key = _init_section_key(seg_init)
                        if (
                            err is None
                            and seg_init is not None
                            and seg_init_key != emitted_init_section
                            and init_item is None
                        ):
                            try:
                                init_url = seg_init.absolute_uri
                                pool = _ensure_pool_for(seg.absolute_uri)
                                recovered_data = self._fetch_init_section_hedged(
                                    pool,
                                    init_url,
                                    hedge_pool,
                                    stop_event,
                                    hedge_delay_sec=hedge_delay_sec,
                                    verify_rounds=1,
                                )
                                init_item = InitSectionData(
                                    segment=seg, payload=recovered_data
                                )
                                logger.debug(
                                    f'Recovered missing InitSectionData for {init_url}'
                                )
                            except Exception as init_exc:
                                err = init_exc
                                last_url = seg_init.absolute_uri

                        if stop_event.is_set():
                            return

                        if err is not None:
                            logger.warning(
                                'Failed to fetch segment: {}\n{}',
                                last_url,
                                format_exception(err),
                            )
                            attempts += 1
                            if attempts > 3:
                                attempts = 0
                                stop_event.set()
                                observer.on_error(FetchSegmentError(err))
                                return
                        else:
                            if init_item is not None:
                                observer.on_next(init_item)
                                emitted_init_section = seg_init_key
                            if seg_item is not None:
                                observer.on_next(seg_item)
                            attempts = 0

            emitter_thread = threading.Thread(
                target=_emitter_loop,
                name=f'SegEmitter-{room_id}',
                daemon=True,
            )
            emitter_thread.start()

            def on_next(seg: m3u8.Segment) -> None:
                nonlocal last_submitted_init, next_submit_seq
                if stop_event.is_set():
                    return

                # Backpressure so memory remains bounded if network stalls
                while not inflight_sem.acquire(timeout=0.2):
                    if stop_event.is_set():
                        return

                if stop_event.is_set():
                    try:
                        inflight_sem.release()
                    except ValueError:
                        pass
                    return

                seg_init = getattr(seg, 'init_section', None)
                seg_init_key = _init_section_key(seg_init)
                need_init = bool(
                    seg_init is not None and seg_init_key != last_submitted_init
                )
                if seg_init is not None:
                    last_submitted_init = seg_init_key

                with cond:
                    seq_id = next_submit_seq
                    next_submit_seq += 1

                try:
                    worker_pool.submit(_download_worker, seq_id, seg, need_init)
                except RuntimeError:
                    try:
                        inflight_sem.release()
                    except ValueError:
                        pass

            def on_error(exc: Exception) -> None:
                nonlocal upstream_error
                with cond:
                    upstream_error = exc
                    cond.notify_all()

            def on_completed() -> None:
                nonlocal upstream_completed
                with cond:
                    upstream_completed = True
                    cond.notify_all()

            def dispose() -> None:
                nonlocal last_submitted_init
                stop_event.set()
                last_submitted_init = None
                with cond:
                    cond.notify_all()
                worker_pool.shutdown(wait=False, cancel_futures=True)
                hedge_pool.shutdown(wait=False, cancel_futures=True)

            subscription.disposable = source.subscribe(
                on_next, on_error, on_completed, scheduler=scheduler
            )

            # Dispose stop_event/executors BEFORE upstream subscription so
            # observe_on_new_thread.dispose().join() never deadlocks waiting on inflight_sem.
            return CompositeDisposable(Disposable(dispose), subscription)

        return Observable(subscribe)

    def _fetch_init_section_hedged(
        self,
        pool: MultiCDNHostPool,
        url: str,
        hedge_pool: ThreadPoolExecutor,
        stop_event: threading.Event,
        *,
        hedge_delay_sec: float,
        verify_rounds: int = 5,
    ) -> bytes:
        data = self._fetch_bytes_hedged(
            pool,
            url,
            hedge_pool,
            stop_event,
            hedge_delay_sec=hedge_delay_sec,
        )
        for _ in range(max(1, verify_rounds)):
            if stop_event.wait(timeout=1.0):
                return data
            _data = self._fetch_bytes_hedged(
                pool,
                url,
                hedge_pool,
                stop_event,
                hedge_delay_sec=hedge_delay_sec,
            )
            if _data == data:
                logger.debug(
                    'Init section checked: '
                    f'crc32 of previous data: {cksum(data)}, '
                    f'crc32 of current data: {cksum(_data)}, '
                    f'init section url: {url}'
                )
                return data
            logger.debug(
                'Init section corrupted: '
                f'crc32 of previous data: {cksum(data)}, '
                f'crc32 of current data: {cksum(_data)}, '
                f'init section url: {url}'
            )
            data = _data
        return data

    def _download_from_host(
        self,
        pool: MultiCDNHostPool,
        url: str,
        host: str,
        cancel_event: threading.Event,
        *,
        expected_size: Optional[int] = None,
        expected_crc32: Optional[str] = None,
        first_byte_event: Optional[threading.Event] = None,
    ) -> bytes:
        target_url = swap_host(url, host)
        session = get_thread_session()
        t0 = time.monotonic()
        received = 0
        fb_ms = 0.0
        status_code: Optional[int] = None
        chunks: List[bytes] = []

        try:
            with session.get(
                target_url,
                headers=self._live.headers,
                timeout=(2.5, 4),
                stream=True,
            ) as resp:
                status_code = resp.status_code
                resp.raise_for_status()
                for chunk in resp.iter_content(chunk_size=32768):
                    if cancel_event.is_set():
                        raise RuntimeError('Cancelled')
                    if not chunk:
                        continue
                    if fb_ms == 0.0:
                        fb_ms = (time.monotonic() - t0) * 1000.0
                        if first_byte_event is not None:
                            first_byte_event.set()
                    chunks.append(chunk)
                    received += len(chunk)

            if cancel_event.is_set():
                raise RuntimeError('Cancelled')

            data = b''.join(chunks)
            if not data:
                raise SegmentDataCorrupted(target_url)

            if expected_size is not None and len(data) != expected_size:
                logger.debug(
                    'Segment data incomplete on {}: '
                    'size expected: {}, size fetched: {}, segment url: {}',
                    host,
                    expected_size,
                    len(data),
                    target_url,
                )
                raise SegmentDataCorrupted(target_url)

            if expected_crc32 is not None:
                actual_crc = cksum(data)
                if actual_crc != expected_crc32:
                    logger.debug(
                        'Segment data corrupted on {}: '
                        'correct crc32: {}, crc32 of segment data: {}, segment url: {}',
                        host,
                        expected_crc32,
                        actual_crc,
                        target_url,
                    )
                    raise SegmentDataCorrupted(target_url)

            elapsed = max(0.001, time.monotonic() - t0)
            pool.success(
                host,
                fb_ms=fb_ms or (elapsed * 1000.0),
                bps=len(data) / elapsed,
                total_ms=elapsed * 1000.0,
            )
            return data
        except Exception as exc:
            if not cancel_event.is_set():
                if status_code is None and isinstance(exc, requests.HTTPError) and exc.response is not None:
                    status_code = exc.response.status_code
                pool.failure(host, received_bytes=received, status_code=status_code)
            raise

    def _race_hosts(
        self,
        pool: MultiCDNHostPool,
        url: str,
        hosts: List[str],
        hedge_pool: ThreadPoolExecutor,
        stop_event: threading.Event,
        *,
        expected_size: Optional[int],
        expected_crc32: Optional[str],
        hedge_delay_sec: float,
    ) -> bytes:
        if len(hosts) == 1:
            data = self._download_from_host(
                pool,
                url,
                hosts[0],
                stop_event,
                expected_size=expected_size,
                expected_crc32=expected_crc32,
            )
            with self._sticky_lock:
                self._sticky_host = hosts[0]
            return data

        cancel_event = threading.Event()
        winner_event = threading.Event()
        primary_done = threading.Event()
        primary_started = threading.Event()
        result_lock = threading.Lock()
        winner_data: Optional[bytes] = None
        winner_host: Optional[str] = None
        errors: List[Exception] = []
        active_count = 0

        def _is_cancelled() -> bool:
            return cancel_event.is_set() or stop_event.is_set()

        class _CombinedEvent:
            def is_set(self) -> bool:
                return _is_cancelled()

        combined_cancel = _CombinedEvent()

        def _run_attempt(host: str, is_primary: bool) -> None:
            nonlocal winner_data, winner_host, active_count
            try:
                data = self._download_from_host(
                    pool,
                    url,
                    host,
                    combined_cancel,  # type: ignore[arg-type]
                    expected_size=expected_size,
                    expected_crc32=expected_crc32,
                    first_byte_event=primary_started if is_primary else None,
                )
                with result_lock:
                    if winner_data is None:
                        winner_data = data
                        winner_host = host
                        cancel_event.set()
                        winner_event.set()
            except Exception as exc:
                with result_lock:
                    errors.append(exc)
            finally:
                if is_primary:
                    primary_done.set()
                with result_lock:
                    active_count -= 1
                    if active_count <= 0:
                        winner_event.set()

        race_t0 = time.monotonic()
        with result_lock:
            active_count = 1
        try:
            hedge_pool.submit(_run_attempt, hosts[0], True)
        except RuntimeError:
            cancel_event.set()
            raise RuntimeError('SegmentFetcher disposed')

        # Stage 1: wait up to hedge_delay_sec for primary to finish OR receive first byte
        deadline_1 = race_t0 + hedge_delay_sec
        while not primary_done.is_set() and not primary_started.is_set() and not stop_event.is_set():
            rem = deadline_1 - time.monotonic()
            if rem <= 0:
                break
            primary_done.wait(timeout=min(0.05, rem))

        # Stage 2: if primary already received first byte and is actively streaming,
        # grant an extended grace window before firing a backup hedge request.
        if (
            winner_data is None
            and not primary_done.is_set()
            and primary_started.is_set()
            and not stop_event.is_set()
        ):
            extended_sec = max(hedge_delay_sec * 2.0, 1.8)
            rem_ext = (race_t0 + extended_sec) - time.monotonic()
            if rem_ext > 0:
                primary_done.wait(timeout=rem_ext)

        if winner_data is not None:
            if winner_host:
                with self._sticky_lock:
                    self._sticky_host = winner_host
            return winner_data

        if not stop_event.is_set():
            with result_lock:
                if winner_data is None:
                    winner_event.clear()
                    active_count += 1
                    try:
                        hedge_pool.submit(_run_attempt, hosts[1], False)
                    except RuntimeError:
                        active_count -= 1
                        if active_count <= 0:
                            winner_event.set()
                        cancel_event.set()
                        raise RuntimeError('SegmentFetcher disposed')

        while not winner_event.wait(timeout=0.2):
            if stop_event.is_set():
                cancel_event.set()
                break

        cancel_event.set()
        if winner_data is not None:
            if winner_host:
                with self._sticky_lock:
                    self._sticky_host = winner_host
            if winner_host and winner_host != hosts[0]:
                penalty_ms = 0.0
                if not stop_event.is_set():
                    elapsed_ms = (time.monotonic() - race_t0) * 1000.0
                    penalty_ms = pool.penalize_slow(hosts[0], elapsed_ms)
                logger.debug(
                    f'MultiCDN hedge won for {hostname_of(url)}: '
                    f'{hosts[0]} -> {winner_host} (penalty={penalty_ms:.0f}ms)'
                )
            return winner_data

        if errors:
            raise errors[-1]
        raise SegmentDataCorrupted(url)

    def _fetch_bytes_hedged(
        self,
        pool: MultiCDNHostPool,
        url: str,
        hedge_pool: ThreadPoolExecutor,
        stop_event: threading.Event,
        *,
        expected_size: Optional[int] = None,
        expected_crc32: Optional[str] = None,
        hedge_delay_sec: float = 0.5,
    ) -> bytes:
        origin_host = hostname_of(url)
        tried_hosts: set[str] = set()
        last_exc: Optional[Exception] = None

        for round_idx in range(2):
            if stop_event.is_set():
                raise RuntimeError('SegmentFetcher disposed')

            if round_idx == 0:
                with self._sticky_lock:
                    sticky_host = self._sticky_host
                picked = pool.pick_with_sticky(sticky_host, count=2)
            else:
                picked = pool.pick(3)
            if not picked and origin_host:
                picked = [origin_host]

            if round_idx > 0:
                fresh = [h for h in picked if h not in tried_hosts]
                hosts = (fresh + [h for h in picked if h in tried_hosts])[:2]
                delay = min(0.25, hedge_delay_sec)
            else:
                hosts = picked[:2]
                delay = hedge_delay_sec

            tried_hosts.update(hosts)
            try:
                return self._race_hosts(
                    pool,
                    url,
                    hosts,
                    hedge_pool,
                    stop_event,
                    expected_size=expected_size,
                    expected_crc32=expected_crc32,
                    hedge_delay_sec=delay,
                )
            except Exception as exc:
                last_exc = exc
                logger.debug(
                    f'MultiCDN round {round_idx + 1} failed for {url} on {hosts}: {repr(exc)}'
                )

        if last_exc is not None:
            raise last_exc
        raise SegmentDataCorrupted(url)

    @retry(
        reraise=True,
        retry=retry_all(
            retry_if_exception_type(
                (requests.exceptions.RequestException, urllib3.exceptions.HTTPError)
            ),
            retry_if_not_exception_type(requests.exceptions.HTTPError),
        ),
        wait=wait_exponential(max=10),
        stop=stop_after_delay(60),
    )
    def _fetch_segment(self, url: str) -> bytes:
        try:
            response = self._session.get(url, headers=self._live.headers, timeout=5)
            response.raise_for_status()
        except Exception as e:
            logger.debug(f'Failed to fetch segment {url}: {repr(e)}')
            raise
        else:
            return response.content

    def _should_retry(self, exc: Exception) -> bool:
        if isinstance(exc, FetchSegmentError):
            return True
        else:
            return False

    def _before_retry(self, exc: Exception) -> None:
        if not isinstance(exc, FetchSegmentError):
            return
        logger.warning(
            'Fetch segments failed continuously, trying to update the stream url.'
        )
        self._stream_url_resolver.reset()
        self._stream_url_resolver.rotate_routes()
