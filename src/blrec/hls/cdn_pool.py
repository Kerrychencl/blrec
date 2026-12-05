from __future__ import annotations

import os
import re
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Callable, Dict, Iterable, List, Optional, Tuple
from urllib.parse import urlsplit, urlunsplit

import requests
from loguru import logger
from requests.adapters import HTTPAdapter

__all__ = (
    'KNOWN_FMP4_HOSTS',
    'MultiCDNHostPool',
    'SharedCDNPool',
    'is_multi_cdn_enabled',
    'is_cn_host',
    'is_overseas_host',
    'is_p2p_host',
    'is_fmp4_bilivideo_url',
    'hostname_of',
    'directory_of',
    'swap_host',
    'get_thread_session',
)

KNOWN_FMP4_HOSTS: Tuple[str, ...] = (
    'd1--cn-gotcha204.bilivideo.com',
    'd1--cn-gotcha208.bilivideo.com',
    'd1--ov-gotcha207.bilivideo.com',
    'd1--ov-gotcha207b.bilivideo.com',
    'd1--ov-gotcha208.bilivideo.com',
    'd1--ov-gotcha208b.bilivideo.com',
)

_LIVE_HOST_RE = re.compile(r'(?:^|\.)bilivideo\.(?:com|cn|net)$', re.IGNORECASE)
_P2P_HOST_RE = re.compile(
    r'(?:^|\.)(?:mcdn\.bilivideo\.(?:com|cn|net)|szbdyd\.com|nexusedgeio\.com|ahdohpiechei\.com)$',
    re.IGNORECASE,
)
_thread_local = threading.local()


def is_multi_cdn_enabled() -> bool:
    return os.environ.get('BLREC_MULTI_CDN', '1').strip().lower() not in ('0', 'false', 'off', 'no')


def hostname_of(url: str) -> str:
    try:
        return (urlsplit(url).hostname or '').lower()
    except Exception:
        return ''


def directory_of(url: str) -> str:
    try:
        path = urlsplit(url).path
        idx = path.rfind('/')
        return path[: idx + 1] if idx >= 0 else ''
    except Exception:
        return ''


def is_cn_host(host: str) -> bool:
    h = (host or '').lower()
    return ('--cn-' in h) or ('-cn-' in h)


def is_overseas_host(host: str) -> bool:
    h = (host or '').lower()
    return ('--ov-' in h) or ('-ov-' in h)


def is_p2p_host(host: str) -> bool:
    h = (host or '').lower()
    return bool(h) and (bool(_P2P_HOST_RE.search(h)) or ('302' in h.split('.', 1)[0]))


def is_fmp4_bilivideo_url(url: str) -> bool:
    try:
        p = urlsplit(url)
        return p.scheme in ('http', 'https') and bool(_LIVE_HOST_RE.search((p.hostname or '').lower())) and '/live-bvc/' in p.path
    except Exception:
        return False


def swap_host(url: str, host: str) -> str:
    p = urlsplit(url)
    return urlunsplit((p.scheme, host, p.path, p.query, p.fragment))


def get_thread_session() -> requests.Session:
    session: Optional[requests.Session] = getattr(_thread_local, 'session', None)
    if session is None:
        session = requests.Session()
        adapter = HTTPAdapter(pool_connections=16, pool_maxsize=16)
        session.mount('http://', adapter)
        session.mount('https://', adapter)
        _thread_local.session = session
    return session


@dataclass
class _HostHealth:
    fb_ms: float = 0.0
    total_ms: float = 0.0
    measured_segments: int = 0
    bps: float = 0.0
    failures: int = 0
    blocked_until: float = 0.0
    proven: bool = False
    empty_replies: int = 0
    banned: bool = False
    permanent_ban: bool = False
    banned_at: float = 0.0
    slow_penalty_ms: float = 0.0
    slow_penalty_at: float = 0.0
    probe_attempts: int = 0
    next_probe_at: float = 0.0
    last_400_at: float = 0.0
    playlist_url: Optional[str] = None


class MultiCDNHostPool:
    """Thread-safe CDN host health tracker and selector for HLS fMP4 live streams."""

    _UNBAN_COOLDOWN_SEC: float = 180.0
    _SLOW_PENALTY_HALF_LIFE_SEC: float = 60.0
    _SLOW_PENALTY_STEP_MIN_MS: float = 200.0
    _SLOW_PENALTY_STEP_MAX_MS: float = 400.0
    _SLOW_PENALTY_MAX_MS: float = 1200.0
    _PROBE_RETRY_COOLDOWN_SEC: float = 45.0
    _PROBE_MAX_RETRIES: int = 2
    _HTTP_400_DEDUP_SEC: float = 2.0

    def __init__(self, now_fn: Optional[Callable[[], float]] = None) -> None:
        self._lock = threading.Lock()
        self._health: Dict[str, _HostHealth] = {}
        self._now = now_fn or time.monotonic
        self._probing: bool = False
        self._probed_hosts: set[str] = set()
        self._prefer_overseas: bool = False

    def _entry(self, host: str) -> _HostHealth:
        h = host.lower()
        item = self._health.get(h)
        if item is None:
            item = _HostHealth()
            self._health[h] = item
        return item

    @staticmethod
    def _is_healthy(item: Optional[_HostHealth], now: float) -> bool:
        return item is not None and item.proven and not item.banned and item.blocked_until <= now

    def add(self, host: str, *, proven: bool = False, playlist_url: Optional[str] = None) -> None:
        h = (host or '').strip().lower()
        if not h:
            return
        with self._lock:
            item = self._entry(h)
            if proven:
                item.proven = True
            if playlist_url:
                item.playlist_url = playlist_url

    def register_candidates(
        self,
        origin_url: str,
        candidate_urls: Iterable[str] = (),
        *,
        include_known_fmp4: bool = True,
    ) -> None:
        origin_host = hostname_of(origin_url)
        if origin_host:
            if is_overseas_host(origin_host):
                with self._lock:
                    self._prefer_overseas = True
            self.add(
                origin_host,
                proven=not is_p2p_host(origin_host),
                playlist_url=origin_url if '.m3u8' in origin_url else None,
            )

        for cand_url in candidate_urls:
            h = hostname_of(cand_url)
            if h and not is_p2p_host(h):
                self.add(
                    h,
                    proven=(h == origin_host),
                    playlist_url=cand_url if '.m3u8' in cand_url else None,
                )

        if include_known_fmp4 and is_fmp4_bilivideo_url(origin_url):
            for h in KNOWN_FMP4_HOSTS:
                if h != origin_host:
                    self.add(h, proven=False)

    def get_playlist_url(self, host: str, fallback_url: str) -> str:
        h = (host or '').lower()
        with self._lock:
            item = self._health.get(h)
            if item and item.playlist_url:
                return item.playlist_url
        return swap_host(fallback_url, h)

    def _current_penalty_ms(self, item: _HostHealth, now: float) -> float:
        if item.slow_penalty_ms <= 0.0 or item.slow_penalty_at <= 0.0:
            return 0.0
        age = max(0.0, now - item.slow_penalty_at)
        decayed = item.slow_penalty_ms * (0.5 ** (age / self._SLOW_PENALTY_HALF_LIFE_SEC))
        if decayed < 10.0:
            item.slow_penalty_ms = item.slow_penalty_at = 0.0
            return 0.0
        return decayed

    def _effective_score_ms(
        self, item: _HostHealth, now: float, *, has_measured_segments: bool
    ) -> float:
        penalty = self._current_penalty_ms(item, now)
        if item.total_ms > 0:
            return item.total_ms + penalty
        if item.fb_ms > 0:
            return item.fb_ms + (400.0 if has_measured_segments else 0.0) + penalty
        return 1e9 + penalty

    def penalize_slow(self, host: str, elapsed_ms: float) -> float:
        h = (host or '').lower()
        if not h:
            return 0.0
        now = self._now()
        with self._lock:
            item = self._entry(h)
            prev = self._current_penalty_ms(item, now)
            added = min(self._SLOW_PENALTY_STEP_MAX_MS, max(self._SLOW_PENALTY_STEP_MIN_MS, float(elapsed_ms) * 0.25))
            item.slow_penalty_ms = min(self._SLOW_PENALTY_MAX_MS, prev + added)
            item.slow_penalty_at = now
            return item.slow_penalty_ms

    def success(
        self,
        host: str,
        fb_ms: float = 0.0,
        bps: float = 0.0,
        *,
        total_ms: float = 0.0,
        is_probe: bool = False,
    ) -> None:
        h = (host or '').lower()
        if not h:
            return
        now = self._now()
        with self._lock:
            item = self._entry(h)
            item.proven = True
            item.banned = item.permanent_ban = False
            item.banned_at = item.blocked_until = 0.0
            item.empty_replies = item.failures = 0
            if item.slow_penalty_ms > 0.0:
                remaining = self._current_penalty_ms(item, now) * 0.5
                item.slow_penalty_ms = remaining if remaining >= 10.0 else 0.0
                item.slow_penalty_at = now if remaining >= 10.0 else 0.0
            if fb_ms > 0:
                item.fb_ms = item.fb_ms * 0.6 + fb_ms * 0.4 if item.fb_ms else fb_ms
            if not is_probe:
                if total_ms > 0:
                    item.total_ms = item.total_ms * 0.6 + total_ms * 0.4 if item.total_ms else total_ms
                    item.measured_segments += 1
                if bps > 0:
                    item.bps = item.bps * 0.6 + bps * 0.4 if item.bps else bps

    def failure(
        self, host: str, *, received_bytes: int = 0, status_code: Optional[int] = None
    ) -> None:
        h = (host or '').lower()
        if not h or status_code == 404:
            return
        now = self._now()
        with self._lock:
            item = self._entry(h)
            if status_code == 400:
                if item.last_400_at > 0 and (now - item.last_400_at) < self._HTTP_400_DEDUP_SEC:
                    return
                item.last_400_at = now
                item.failures += 1
                item.blocked_until = now + min(6.0, 1.5 * item.failures)
                return
            item.failures += 1
            if status_code == 403 and len(self._health) > 1:
                if not item.permanent_ban:
                    logger.debug(f'MultiCDN permanently banned host {h} for stream due to HTTP 403')
                item.banned = item.permanent_ban = True
                item.banned_at = now
                return
            item.blocked_until = now + min(20.0, 1.5 * (2 ** min(item.failures, 3)))
            if received_bytes <= 0:
                item.empty_replies += 1
                if item.empty_replies >= 3 and not item.banned and len(self._health) > 1:
                    item.banned = True
                    item.banned_at = now
                    logger.debug(f'MultiCDN temporarily banned host {h} after {item.empty_replies} empty failures')

    def _maybe_unban(self, now: float) -> None:
        for item in self._health.values():
            if (
                item.banned
                and not item.permanent_ban
                and item.banned_at > 0
                and (now - item.banned_at) >= self._UNBAN_COOLDOWN_SEC
            ):
                item.banned = False
                item.banned_at = item.blocked_until = 0.0
                item.empty_replies = item.failures = 0

    def pick(self, count: int = 2) -> List[str]:
        now = self._now()
        with self._lock:
            self._maybe_unban(now)
            all_items = list(self._health.items())
            if not all_items:
                return []
            pool = (
                [(h, it) for h, it in all_items if not it.banned and it.blocked_until <= now]
                or [(h, it) for h, it in all_items if not it.banned]
                or [(h, it) for h, it in all_items if not it.permanent_ban]
                or all_items
            )
            has_measured = any(it.measured_segments > 0 for _, it in pool)
            prefer_ov = self._prefer_overseas
            pool.sort(
                key=lambda pair: (
                    not pair[1].proven,
                    1 if (prefer_ov and is_cn_host(pair[0])) else 0,
                    self._effective_score_ms(pair[1], now, has_measured_segments=has_measured),
                    -(pair[1].bps or 0.0),
                )
            )
            return [h for h, _ in pool[: max(1, count)]]

    def pick_all(self) -> List[str]:
        with self._lock:
            total = len(self._health)
        return self.pick(max(1, total))

    def _pick_sticky(
        self,
        current_host: Optional[str],
        limit: Optional[int],
        *,
        break_on_penalty: bool,
        min_gain_ms: float,
        max_ratio: float,
    ) -> List[str]:
        hosts = self.pick_all()
        cur = (current_host or '').strip().lower()
        clip = (lambda seq: seq[: max(1, limit)]) if limit is not None else (lambda seq: seq)
        if not cur or len(hosts) <= 1 or cur == hosts[0] or cur not in hosts:
            return clip(hosts)

        now = self._now()
        with self._lock:
            cur_item = self._health.get(cur)
            best_item = self._health.get(hosts[0])
            if not self._is_healthy(cur_item, now) or (
                break_on_penalty and self._current_penalty_ms(cur_item, now) > 0.0  # type: ignore[arg-type]
            ):
                return clip(hosts)
            if (
                self._prefer_overseas
                and is_cn_host(cur)
                and not is_cn_host(hosts[0])
                and self._is_healthy(best_item, now)
            ):
                return clip(hosts)

            has_measured = any(it.measured_segments > 0 for it in self._health.values())
            score = lambda it: (
                self._effective_score_ms(it, now, has_measured_segments=has_measured)
                if it is not None and (it.total_ms > 0 or it.fb_ms > 0)
                else 0.0
            )
            cur_score, best_score = score(cur_item), score(best_item)
            if (
                self._is_healthy(best_item, now)
                and best_score > 0
                and cur_score > 0
                and (cur_score - best_score) >= min_gain_ms
                and best_score <= cur_score * max_ratio
            ):
                return clip(hosts)

        return clip([cur] + [h for h in hosts if h != cur])

    def pick_all_with_sticky(
        self,
        current_host: Optional[str],
        *,
        min_gain_ms: float = 150.0,
        max_ratio: float = 0.6,
    ) -> List[str]:
        """Return hosts keeping current_host first unless unhealthy or clearly slower."""
        return self._pick_sticky(
            current_host, None, break_on_penalty=False, min_gain_ms=min_gain_ms, max_ratio=max_ratio
        )

    def pick_with_sticky(
        self,
        current_host: Optional[str],
        count: int = 2,
        *,
        min_gain_ms: float = 150.0,
        max_ratio: float = 0.6,
    ) -> List[str]:
        """Return up to `count` hosts, keeping current_host first unless penalized, unhealthy, or clearly slower."""
        return self._pick_sticky(
            current_host, count, break_on_penalty=True, min_gain_ms=min_gain_ms, max_ratio=max_ratio
        )

    def _unproven_unlocked(self, now: float) -> List[str]:
        return [
            h
            for h, it in self._health.items()
            if not it.proven and not it.banned and h not in self._probed_hosts and now >= it.next_probe_at
        ]

    def unproven(self) -> List[str]:
        now = self._now()
        with self._lock:
            return self._unproven_unlocked(now)

    def probe_candidates_async(
        self,
        sample_url: str,
        headers: Dict[str, str],
        stop_event: Optional[threading.Event] = None,
    ) -> None:
        now = self._now()
        with self._lock:
            if self._probing:
                return
            targets = self._unproven_unlocked(now)
            if not targets:
                return
            self._probing = True

        def _mark_retryable(host: str, reason: str) -> None:
            t_now = self._now()
            with self._lock:
                item = self._entry(host)
                if item.probe_attempts < self._PROBE_MAX_RETRIES:
                    item.probe_attempts += 1
                    item.next_probe_at = t_now + self._PROBE_RETRY_COOLDOWN_SEC
                    logger.debug(
                        f'MultiCDN probe retry scheduled ({item.probe_attempts}/{self._PROBE_MAX_RETRIES}) '
                        f'for {host} in {self._PROBE_RETRY_COOLDOWN_SEC:.0f}s ({reason})'
                    )
                else:
                    self._probed_hosts.add(host)
                    logger.debug(f'MultiCDN probe exhausted retries for {host} ({reason})')

        def _probe_one(host: str) -> None:
            if stop_event and stop_event.is_set():
                return
            req_headers = {**headers, 'Range': 'bytes=0-2047'}
            t0 = self._now()
            try:
                resp = get_thread_session().get(swap_host(sample_url, host), headers=req_headers, timeout=3)
                status, body_len = resp.status_code, len(resp.content)
                resp.close()
                if status in (200, 206) and body_len > 0:
                    fb_ms = (self._now() - t0) * 1000.0
                    self.success(host, fb_ms=fb_ms, bps=0.0, is_probe=True)
                    with self._lock:
                        self._probed_hosts.add(host)
                    logger.debug(f'MultiCDN probe succeeded: {host} ({fb_ms:.0f} ms)')
                elif status == 404:
                    _mark_retryable(host, 'HTTP 404')
                else:
                    self.failure(host, received_bytes=body_len, status_code=status)
                    with self._lock:
                        self._probed_hosts.add(host)
                    kind = 'rejected permanently' if status == 403 else 'rejected'
                    logger.debug(f'MultiCDN probe {kind}: {host} (HTTP {status})')
            except Exception as e:
                _mark_retryable(host, repr(e))

        def _run_probes() -> None:
            try:
                with ThreadPoolExecutor(max_workers=min(4, len(targets)), thread_name_prefix='MultiCDNProbe') as pool:
                    list(pool.map(_probe_one, targets))
            finally:
                with self._lock:
                    self._probing = False

        threading.Thread(target=_run_probes, name='MultiCDNProbe', daemon=True).start()


class SharedCDNPool:
    """Shares a single MultiCDNHostPool across PlaylistFetcher and SegmentFetcher per stream directory."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._current_dir: str = ''
        self._pool: MultiCDNHostPool = MultiCDNHostPool()

    def get_pool(
        self, url: str, candidate_urls: Iterable[str] = (), *, include_known_fmp4: bool = True
    ) -> MultiCDNHostPool:
        url_dir = directory_of(url)
        with self._lock:
            if url_dir and url_dir != self._current_dir:
                self._current_dir = url_dir
                self._pool = MultiCDNHostPool()
            pool = self._pool
        pool.register_candidates(url, candidate_urls, include_known_fmp4=include_known_fmp4)
        return pool
