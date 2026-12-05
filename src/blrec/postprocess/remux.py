import os
import re
from contextlib import suppress
from subprocess import PIPE, Popen, TimeoutExpired
from typing import Any, Final, List, Optional, Union

import attr
from reactivex import Observable, abc, create
from reactivex.disposable import CompositeDisposable, Disposable, SerialDisposable
from reactivex.scheduler.currentthreadscheduler import CurrentThreadScheduler
from tqdm import tqdm

from blrec.path.helpers import video_path

__all__ = 'RemuxingResult', 'remux_video'

_ERROR_PATTERN = re.compile(
    r'\b(error|missing|invalid|corrupt|illegal|overflow|out of range)\b', re.IGNORECASE
)
_EMPTY_MEDIA_PATTERN = re.compile(r'video:\s*0\s*KiB\s+audio:\s*0\s*KiB', re.IGNORECASE)
_SIZE_PATTERN: Final = re.compile(r'size=\s*(?P<number>\d+)(?P<unit>[a-zA-Z]?B)')
_UNIT_MULT = {'B': 1, 'kB': 1024, 'MB': 1024**2, 'GB': 1024**3}


@attr.s(auto_attribs=True, slots=True, frozen=True)
class RemuxingProgress:
    count: int
    total: int


@attr.s(auto_attribs=True, slots=True, frozen=True)
class RemuxingResult:
    return_code: int
    output: str

    def is_done(self) -> bool:
        return self.return_code == 0

    def is_empty_output(self) -> bool:
        return 'Output file is empty' in self.output or _EMPTY_MEDIA_PATTERN.search(self.output) is not None

    def is_successful(self) -> bool:
        return self.is_done() and not self.is_empty_output() and not self.may_timestamps_incorrect() and not self.has_errors()

    def is_warned(self) -> bool:
        return self.is_done() and self.may_timestamps_incorrect()

    def is_failed(self) -> bool:
        return not self.is_done() or self.has_errors()

    def has_errors(self) -> bool:
        return _ERROR_PATTERN.search(self.output) is not None

    def may_timestamps_incorrect(self) -> bool:
        return 'Non-monotonous DTS in output stream' in self.output


def _parse_size(line: str) -> int:
    match = _SIZE_PATTERN.search(line)
    assert match is not None
    unit = match.group('unit')
    if unit not in _UNIT_MULT:
        raise ValueError(unit)
    return int(match.group('number')) * _UNIT_MULT[unit]


def _should_output_line(line: str) -> bool:
    s = line.strip()
    return not (
        s.startswith(('frame=', 'Press [q]'))
        or (s.startswith('[hls') and 'Opening' in s and 'for reading' in s)
    )


def remux_video(
    in_path: str,
    out_path: str,
    metadata_path: Optional[str] = None,
    *,
    display_progress: bool = False,
    remove_filler_data: bool = False,
) -> Observable[Union[RemuxingProgress, RemuxingResult]]:
    src = video_path(in_path) if in_path.endswith('.m3u8') else in_path
    total, postfix = os.path.getsize(src), os.path.basename(src)

    def subscribe(
        observer: abc.ObserverBase[Union[RemuxingProgress, RemuxingResult]],
        scheduler: Optional[abc.SchedulerBase] = None,
    ) -> abc.DisposableBase:
        _scheduler = scheduler or CurrentThreadScheduler.singleton()
        disposed = False
        cancelable = SerialDisposable()
        proc_ref: Optional[Popen[str]] = None

        def action(scheduler: abc.SchedulerBase, state: Optional[Any] = None) -> None:
            nonlocal proc_ref
            if disposed:
                return
            args: List[str] = ['ffmpeg', '-i', in_path]
            if metadata_path is not None:
                args.extend(['-i', metadata_path, '-map_metadata', '1'])
            args.extend(['-codec', 'copy'])
            if remove_filler_data:
                args.extend(['-bsf:v', 'filter_units=remove_types=12'])
            args.extend([out_path, '-y'])

            out_lines: List[str] = []
            with tqdm(
                desc='Remuxing', total=total, unit='B', unit_scale=True,
                unit_divisor=1024, postfix=postfix, disable=not display_progress,
            ) as pbar:
                try:
                    with Popen(args, stderr=PIPE, encoding='utf8', errors='backslashreplace') as process:
                        proc_ref = process
                        assert process.stderr is not None
                        while not disposed:
                            line = process.stderr.readline()
                            if not line:
                                if process.poll() is not None:
                                    break
                                continue
                            with suppress(Exception):
                                size = _parse_size(line)
                                pbar.update(size - pbar.n)
                                observer.on_next(RemuxingProgress(size, total))
                            if _should_output_line(line):
                                out_lines.append(line)

                        if disposed and process.poll() is None:
                            with suppress(Exception):
                                process.terminate()
                            try:
                                process.wait(timeout=3)
                            except TimeoutExpired:
                                with suppress(Exception):
                                    process.kill()
                                with suppress(Exception):
                                    process.wait()

                        if not disposed and process.returncode == 0:
                            pbar.update(total)
                            observer.on_next(RemuxingProgress(total, total))
                except Exception as e:
                    if not disposed:
                        observer.on_error(e)
                else:
                    if not disposed:
                        observer.on_next(RemuxingResult(process.returncode, ''.join(out_lines)))
                        observer.on_completed()
                finally:
                    proc_ref = None

        cancelable.disposable = _scheduler.schedule(action)

        def dispose() -> None:
            nonlocal disposed
            disposed = True
            proc = proc_ref
            if proc is not None and proc.poll() is None:
                with suppress(Exception):
                    proc.terminate()

        return CompositeDisposable(cancelable, Disposable(dispose))

    return create(subscribe)
