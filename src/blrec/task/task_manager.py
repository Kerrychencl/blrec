from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any, Awaitable, Callable, Dict, Iterable, Iterator, Optional

import aiohttp
import attr
from loguru import logger
from tenacity import retry, retry_if_exception_type, stop_after_delay, wait_exponential

from blrec.utils.libc import malloc_trim

from ..bili.exceptions import ApiRequestError
from ..core.typing import MetaData
from ..exception import NotFoundError, submit_exception
from ..flv.operators import StreamProfile
from ..setting import (
    BiliApiSettings,
    DanmakuSettings,
    HeaderSettings,
    OutputSettings,
    PostprocessingSettings,
    RecorderSettings,
    TaskSettings,
)
from .models import DanmakuFileDetail, TaskData, TaskParam, VideoFileDetail
from .task import RecordTask

if TYPE_CHECKING:
    from ..setting import SettingsManager

__all__ = ('RecordTaskManager',)

_TASK_PARAM_FIELDS = tuple(f.name for f in attr.fields(TaskParam))


def _copy_attrs(dst: Any, src: Any, fields: Iterable[str]) -> None:
    for name in fields:
        setattr(dst, name, getattr(src, name))


class RecordTaskManager:
    def __init__(self, settings_manager: SettingsManager) -> None:
        self._settings_manager = settings_manager
        self._tasks: Dict[int, RecordTask] = {}

    async def load_all_tasks(self) -> None:
        logger.info('Loading all tasks...')
        settings_list = self._settings_manager.get_settings({'tasks'}).tasks
        assert settings_list is not None
        for settings in settings_list:
            try:
                await self.add_task(settings)
            except Exception as e:
                submit_exception(e)
        logger.info('Load all tasks complete')

    async def destroy_all_tasks(self) -> None:
        logger.debug('Destroying all tasks...')
        for task in self._tasks.values():
            if task.ready:
                await task.destroy()
        self._tasks.clear()
        malloc_trim(0)
        logger.debug('Successfully destroyed all task')

    def has_task(self, room_id: int) -> bool:
        return room_id in self._tasks

    @retry(
        reraise=True,
        retry=retry_if_exception_type((asyncio.TimeoutError, aiohttp.ClientError, ApiRequestError)),
        wait=wait_exponential(max=10),
        stop=stop_after_delay(60),
    )
    async def add_task(self, settings: TaskSettings) -> None:
        logger.info(f'Adding task {settings.room_id}...')
        task = RecordTask(settings.room_id)
        self._tasks[settings.room_id] = task
        try:
            bili_api = self._settings_manager.get_settings({'bili_api'}).bili_api
            assert bili_api is not None
            self.apply_task_bili_api_settings(settings.room_id, bili_api)
            await self._settings_manager.apply_task_header_settings(
                settings.room_id, settings.header, restart_danmaku_client=False
            )
            await task.setup()
            self._settings_manager.apply_task_output_settings(settings.room_id, settings.output)
            self._settings_manager.apply_task_danmaku_settings(settings.room_id, settings.danmaku)
            self._settings_manager.apply_task_recorder_settings(settings.room_id, settings.recorder)
            self._settings_manager.apply_task_postprocessing_settings(
                settings.room_id, settings.postprocessing
            )
            if settings.enable_monitor:
                await task.enable_monitor()
            if settings.enable_recorder:
                await task.enable_recorder()
        except BaseException as e:
            logger.error(f'Failed to add task {settings.room_id} due to: {repr(e)}')
            await task.destroy()
            del self._tasks[settings.room_id]
            raise
        logger.info(f'Successfully added task {settings.room_id}')

    async def _for_all_ready(
        self, label: str, op: Callable[[int], Awaitable[None]], *, copy: bool = False, trim: bool = False
    ) -> None:
        logger.debug(f'{label}...')
        items = list(self._tasks.items()) if copy else self._tasks.items()
        for room_id, task in items:
            if task.ready:
                await op(room_id)
        if trim:
            malloc_trim(0)

    async def remove_task(self, room_id: int) -> None:
        logger.debug(f'Removing task {room_id}...')
        task = self._get_task(room_id, check_ready=True)
        await task.disable_recorder(force=True)
        await task.disable_monitor()
        await task.destroy()
        del self._tasks[room_id]
        malloc_trim(0)
        logger.debug(f'Removed task {room_id}')

    async def remove_all_tasks(self) -> None:
        await self._for_all_ready('Removing all tasks', self.remove_task, copy=True, trim=True)
        logger.debug('Removed all tasks')

    async def start_task(self, room_id: int) -> None:
        logger.debug(f'Starting task {room_id}...')
        task = self._get_task(room_id, check_ready=True)
        await task.update_info()
        await task.enable_monitor()
        await task.enable_recorder()
        logger.debug(f'Started task {room_id}')

    async def stop_task(self, room_id: int, force: bool = False) -> None:
        logger.debug(f'Stopping task {room_id}...')
        task = self._get_task(room_id, check_ready=True)
        await task.disable_recorder(force)
        await task.disable_monitor()
        logger.debug(f'Stopped task {room_id}')

    async def start_all_tasks(self) -> None:
        await self._for_all_ready('Starting all tasks', self.start_task)
        logger.debug('Started all tasks')

    async def stop_all_tasks(self, force: bool = False) -> None:
        await self._for_all_ready('Stopping all tasks', lambda r: self.stop_task(r, force=force))
        logger.debug('Stopped all tasks')

    async def enable_task_monitor(self, room_id: int) -> None:
        logger.debug(f'Enabling live monitor for task {room_id}...')
        await self._get_task(room_id, check_ready=True).enable_monitor()
        logger.debug(f'Enabled live monitor for task {room_id}')

    async def disable_task_monitor(self, room_id: int) -> None:
        logger.debug(f'Disabling live monitor for task {room_id}...')
        await self._get_task(room_id, check_ready=True).disable_monitor()
        logger.debug(f'Disabled live monitor for task {room_id}')

    async def enable_all_task_monitors(self) -> None:
        await self._for_all_ready('Enabling live monitor for all tasks', self.enable_task_monitor)
        logger.debug('Enabled live monitor for all tasks')

    async def disable_all_task_monitors(self) -> None:
        await self._for_all_ready('Disabling live monitor for all tasks', self.disable_task_monitor)
        logger.debug('Disabled live monitor for all tasks')

    async def enable_task_recorder(self, room_id: int) -> None:
        logger.debug(f'Enabling recorder for task {room_id}...')
        await self._get_task(room_id, check_ready=True).enable_recorder()
        logger.debug(f'Enabled recorder for task {room_id}')

    async def disable_task_recorder(self, room_id: int, force: bool = False) -> None:
        logger.debug(f'Disabling recorder for task {room_id}...')
        await self._get_task(room_id, check_ready=True).disable_recorder(force)
        logger.debug(f'Disabled recorder for task {room_id}')

    async def enable_all_task_recorders(self) -> None:
        await self._for_all_ready('Enabling recorder for all tasks', self.enable_task_recorder)
        logger.debug('Enabled recorder for all tasks')

    async def disable_all_task_recorders(self, force: bool = False) -> None:
        await self._for_all_ready(
            'Disabling recorder for all tasks', lambda r: self.disable_task_recorder(r, force=force)
        )
        logger.debug('Disabled recorder for all tasks')

    def get_task_data(self, room_id: int) -> TaskData:
        return self._make_task_data(self._get_task(room_id, check_ready=True))

    def get_all_task_data(self) -> Iterator[TaskData]:
        for task in self._tasks.values():
            if task.ready:
                yield self._make_task_data(task)

    def get_task_param(self, room_id: int) -> TaskParam:
        return self._make_task_param(self._get_task(room_id, check_ready=True))

    def get_task_metadata(self, room_id: int) -> Optional[MetaData]:
        return self._get_task(room_id, check_ready=True).metadata

    def get_task_stream_profile(self, room_id: int) -> StreamProfile:
        return self._get_task(room_id, check_ready=True).stream_profile

    def get_task_video_file_details(self, room_id: int) -> Iterator[VideoFileDetail]:
        yield from self._get_task(room_id, check_ready=True).video_file_details

    def get_task_danmaku_file_details(self, room_id: int) -> Iterator[DanmakuFileDetail]:
        yield from self._get_task(room_id, check_ready=True).danmaku_file_details

    def can_cut_stream(self, room_id: int) -> bool:
        return self._get_task(room_id, check_ready=True).can_cut_stream()

    def cut_stream(self, room_id: int) -> bool:
        return self._get_task(room_id, check_ready=True).cut_stream()

    async def update_task_info(self, room_id: int) -> None:
        logger.debug(f'Updating info for task {room_id}...')
        await self._get_task(room_id, check_ready=True).update_info(raise_exception=True)
        logger.debug(f'Updated info for task {room_id}')

    async def update_all_task_infos(self) -> None:
        await self._for_all_ready('Updating info for all tasks', self.update_task_info)
        logger.debug('Updated info for all tasks')

    def apply_task_bili_api_settings(self, room_id: int, settings: BiliApiSettings) -> None:
        _copy_attrs(self._get_task(room_id), settings, ('base_api_urls', 'base_live_api_urls', 'base_play_info_api_urls'))

    async def apply_task_header_settings(
        self, room_id: int, settings: HeaderSettings, *, restart_danmaku_client: bool = True
    ) -> None:
        task = self._get_task(room_id)
        changed = False
        for attr_name in ('user_agent', 'cookie'):
            val = getattr(settings, attr_name)
            if getattr(task, attr_name) != val:
                setattr(task, attr_name, val)
                changed = True
        if changed and restart_danmaku_client:
            await task.restart_danmaku_client()

    def apply_task_output_settings(self, room_id: int, settings: OutputSettings) -> None:
        _copy_attrs(self._get_task(room_id), settings, ('out_dir', 'path_template', 'filesize_limit', 'duration_limit'))

    def apply_task_danmaku_settings(self, room_id: int, settings: DanmakuSettings) -> None:
        _copy_attrs(
            self._get_task(room_id),
            settings,
            ('danmu_uname', 'record_gift_send', 'record_free_gifts', 'record_guard_buy', 'record_super_chat', 'save_raw_danmaku'),
        )

    def apply_task_recorder_settings(self, room_id: int, settings: RecorderSettings) -> None:
        _copy_attrs(
            self._get_task(room_id),
            settings,
            (
                'stream_format', 'recording_mode', 'quality_number', 'fmp4_stream_timeout',
                'read_timeout', 'disconnection_timeout', 'buffer_size', 'save_cover', 'cover_save_strategy',
            ),
        )

    def apply_task_postprocessing_settings(self, room_id: int, settings: PostprocessingSettings) -> None:
        _copy_attrs(self._get_task(room_id), settings, ('remux_to_mp4', 'inject_extra_metadata', 'delete_source'))

    def _get_task(self, room_id: int, check_ready: bool = False) -> RecordTask:
        try:
            task = self._tasks[room_id]
        except KeyError:
            raise NotFoundError(f'no task for the room {room_id}')
        if check_ready and not task.ready:
            raise NotFoundError(f'the task {room_id} is not ready yet')
        return task

    def _make_task_param(self, task: RecordTask) -> TaskParam:
        return TaskParam(**{name: getattr(task, name) for name in _TASK_PARAM_FIELDS})

    def _make_task_data(self, task: RecordTask) -> TaskData:
        return TaskData(user_info=task.user_info, room_info=task.room_info, task_status=task.status)
