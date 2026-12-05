from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any, Iterable, Optional, cast

from ..exception import NotFoundError
from ..logging import configure_logger
from ..webhook import WebHook
from .helpers import shadow_settings, update_settings
from .models import (
    DanmakuOptions,
    HeaderOptions,
    OutputOptions,
    PostprocessingOptions,
    RecorderOptions,
    Settings,
    SettingsIn,
    SettingsOut,
    TaskOptions,
    TaskSettings,
)
from .typing import KeySetOfSettings

if TYPE_CHECKING:
    from ..application import Application
    from ..notification import Notifier

_NOTIFIER_FIELDS = (
    'notify_began', 'notify_ended', 'notify_error', 'notify_space',
    'began_message_type', 'began_message_title', 'began_message_content',
    'ended_message_type', 'ended_message_title', 'ended_message_content',
    'space_message_type', 'space_message_title', 'space_message_content',
    'error_message_type', 'error_message_title', 'error_message_content',
)


def _copy_attrs(dst: Any, src: Any, fields: Iterable[str]) -> None:
    for f in fields:
        setattr(dst, f, getattr(src, f))


class SettingsManager:
    def __init__(self, app: Application, settings: Settings) -> None:
        self._app = app
        self._settings = settings

    def get_settings(
        self, include: Optional[KeySetOfSettings] = None, exclude: Optional[KeySetOfSettings] = None
    ) -> SettingsOut:
        return SettingsOut(**self._settings.dict(include=include, exclude=exclude))

    async def change_settings(self, settings: SettingsIn) -> SettingsOut:
        changed = False
        for name in settings.__fields_set__:
            src, dst = getattr(settings, name), getattr(self._settings, name)
            if src == dst:
                continue
            if isinstance(src, list):
                assert isinstance(dst, list)
                setattr(self._settings, name, src)
            else:
                update_settings(src, dst)
            changed = True
            func = getattr(self, f'apply_{name}_settings')
            if asyncio.iscoroutinefunction(func):
                await func()
            else:
                func()
        if changed:
            await self.dump_settings()
        return self.get_settings(cast(KeySetOfSettings, settings.__fields_set__))

    def get_task_options(self, room_id: int) -> TaskOptions:
        if settings := self.find_task_settings(room_id):
            return TaskOptions.from_settings(settings)
        raise NotFoundError(f'task settings of room {room_id} not found')

    async def change_task_options(self, room_id: int, options: TaskOptions) -> TaskOptions:
        settings = self.find_task_settings(room_id)
        assert settings is not None
        changed = False
        for name in options.__fields_set__:
            src, dst = getattr(options, name), getattr(settings, name)
            if src == dst:
                continue
            update_settings(src, dst)
            changed = True
            func = getattr(self, f'apply_task_{name}_settings')
            if asyncio.iscoroutinefunction(func):
                await func(room_id, dst)
            else:
                func(room_id, dst)
        if changed:
            await self.dump_settings()
        return TaskOptions.from_settings(settings)

    async def dump_settings(self) -> None:
        await asyncio.get_running_loop().run_in_executor(None, self._settings.dump)

    def has_task_settings(self, room_id: int) -> bool:
        return self.find_task_settings(room_id) is not None

    def find_task_settings(self, room_id: int) -> Optional[TaskSettings]:
        return next((s for s in self._settings.tasks if s.room_id == room_id), None)

    async def add_task_settings(self, room_id: int) -> TaskSettings:
        settings = TaskSettings(room_id=room_id)
        self._settings.tasks = [*self._settings.tasks, settings]
        await self.dump_settings()
        return settings.copy(deep=True)

    async def remove_task_settings(self, room_id: int) -> None:
        settings = self.find_task_settings(room_id)
        if settings is None:
            raise NotFoundError(f'The room {room_id} is not existed')
        self._settings.tasks.remove(settings)
        await self.dump_settings()

    async def remove_all_task_settings(self) -> None:
        self._settings.tasks.clear()
        await self.dump_settings()

    async def _set_task_flags(self, room_id: Optional[int], **flags: bool) -> None:
        targets = self._settings.tasks if room_id is None else [self.find_task_settings(room_id)]
        for s in targets:
            assert s is not None
            for k, v in flags.items():
                setattr(s, k, v)
        await self.dump_settings()

    async def mark_task_enabled(self, room_id: int) -> None:
        await self._set_task_flags(room_id, enable_monitor=True, enable_recorder=True)

    async def mark_task_disabled(self, room_id: int) -> None:
        await self._set_task_flags(room_id, enable_monitor=False, enable_recorder=False)

    async def mark_all_tasks_enabled(self) -> None:
        await self._set_task_flags(None, enable_monitor=True, enable_recorder=True)

    async def mark_all_tasks_disabled(self) -> None:
        await self._set_task_flags(None, enable_monitor=False, enable_recorder=False)

    async def mark_task_monitor_enabled(self, room_id: int) -> None:
        await self._set_task_flags(room_id, enable_monitor=True)

    async def mark_task_monitor_disabled(self, room_id: int) -> None:
        await self._set_task_flags(room_id, enable_monitor=False)

    async def mark_all_task_monitors_enabled(self) -> None:
        await self._set_task_flags(None, enable_monitor=True)

    async def mark_all_task_monitors_disabled(self) -> None:
        await self._set_task_flags(None, enable_monitor=False)

    async def mark_task_recorder_enabled(self, room_id: int) -> None:
        await self._set_task_flags(room_id, enable_recorder=True)

    async def mark_task_recorder_disabled(self, room_id: int) -> None:
        await self._set_task_flags(room_id, enable_recorder=False)

    async def mark_all_task_recorders_enabled(self) -> None:
        await self._set_task_flags(None, enable_recorder=True)

    async def mark_all_task_recorders_disabled(self) -> None:
        await self._set_task_flags(None, enable_recorder=False)

    def _shadow(self, section: str, options: Any) -> Any:
        final = getattr(self._settings, section).copy()
        shadow_settings(options, final)
        return final

    async def apply_task_header_settings(
        self, room_id: int, options: HeaderOptions, *, restart_danmaku_client: bool = True
    ) -> None:
        await self._app._task_manager.apply_task_header_settings(
            room_id, self._shadow('header', options), restart_danmaku_client=restart_danmaku_client
        )

    def apply_task_danmaku_settings(self, room_id: int, options: DanmakuOptions) -> None:
        self._app._task_manager.apply_task_danmaku_settings(room_id, self._shadow('danmaku', options))

    def apply_task_recorder_settings(self, room_id: int, options: RecorderOptions) -> None:
        self._app._task_manager.apply_task_recorder_settings(room_id, self._shadow('recorder', options))

    def apply_task_output_settings(self, room_id: int, options: OutputOptions) -> None:
        self._app._task_manager.apply_task_output_settings(room_id, self._shadow('output', options))

    def apply_task_postprocessing_settings(self, room_id: int, options: PostprocessingOptions) -> None:
        self._app._task_manager.apply_task_postprocessing_settings(
            room_id, self._shadow('postprocessing', options)
        )

    async def apply_output_settings(self) -> None:
        for s in self._settings.tasks:
            self.apply_task_output_settings(s.room_id, s.output)
        out_dir = self._settings.output.out_dir
        self._app._out_dir = self._app._space_monitor.path = self._app._space_reclaimer.path = out_dir

    def apply_logging_settings(self) -> None:
        log = self._settings.logging
        configure_logger(log_dir=log.log_dir, console_log_level=log.console_log_level, backup_count=log.backup_count)

    def apply_bili_api_settings(self) -> None:
        for s in self._settings.tasks:
            self._app._task_manager.apply_task_bili_api_settings(s.room_id, self._settings.bili_api)

    async def apply_header_settings(self) -> None:
        for s in self._settings.tasks:
            await self.apply_task_header_settings(s.room_id, s.header)

    def apply_danmaku_settings(self) -> None:
        for s in self._settings.tasks:
            self.apply_task_danmaku_settings(s.room_id, s.danmaku)

    def apply_recorder_settings(self) -> None:
        for s in self._settings.tasks:
            self.apply_task_recorder_settings(s.room_id, s.recorder)

    def apply_postprocessing_settings(self) -> None:
        for s in self._settings.tasks:
            self.apply_task_postprocessing_settings(s.room_id, s.postprocessing)

    def apply_space_settings(self) -> None:
        self.apply_space_monitor_settings()
        self.apply_space_reclaimer_settings()

    def apply_space_monitor_settings(self) -> None:
        s = self._settings.space
        self._app._space_monitor.check_interval = s.check_interval
        self._app._space_monitor.space_threshold = s.space_threshold

    def apply_space_reclaimer_settings(self) -> None:
        self._app._space_reclaimer.recycle_records = self._settings.space.recycle_records

    def _apply_notifier(self, notifier: Notifier, settings: Any, provider_fields: Iterable[str]) -> None:
        _copy_attrs(notifier.provider, settings, provider_fields)  # type: ignore[attr-defined]
        notifier.enable() if settings.enabled else notifier.disable()
        _copy_attrs(notifier, settings, _NOTIFIER_FIELDS)

    def apply_email_notification_settings(self) -> None:
        self._apply_notifier(
            self._app._email_notifier,
            self._settings.email_notification,
            ('src_addr', 'dst_addr', 'auth_code', 'smtp_host', 'smtp_port'),
        )

    def apply_serverchan_notification_settings(self) -> None:
        self._apply_notifier(
            self._app._serverchan_notifier, self._settings.serverchan_notification, ('sendkey',)
        )

    def apply_pushdeer_notification_settings(self) -> None:
        self._apply_notifier(
            self._app._pushdeer_notifier, self._settings.pushdeer_notification, ('server', 'pushkey')
        )

    def apply_pushplus_notification_settings(self) -> None:
        self._apply_notifier(
            self._app._pushplus_notifier, self._settings.pushplus_notification, ('token', 'topic')
        )

    def apply_telegram_notification_settings(self) -> None:
        self._apply_notifier(
            self._app._telegram_notifier, self._settings.telegram_notification, ('token', 'chatid', 'server')
        )

    def apply_bark_notification_settings(self) -> None:
        self._apply_notifier(
            self._app._bark_notifier, self._settings.bark_notification, ('server', 'pushkey')
        )

    def apply_webhooks_settings(self) -> None:
        self._app._webhook_emitter.webhooks = [WebHook.from_settings(s) for s in self._settings.webhooks]
