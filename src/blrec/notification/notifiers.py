import asyncio
import os
from abc import ABC, abstractmethod
from datetime import datetime
from typing import Any, Dict, Final, Optional, Tuple

import attr
import humanize
from liquid import Environment
from liquid.filter import math_filter
from loguru import logger
from pkg_resources import resource_string
from tenacity import AsyncRetrying, retry_if_exception, stop_after_delay, wait_exponential

from ..event import Error, ErrorData, EventCenter, LiveBeganEvent, LiveEndedEvent, SpaceNoEnoughEvent
from ..event.typing import Event
from ..exception import ExceptionCenter, format_exception
from ..setting.typing import MessageType
from ..utils.mixins import SwitchableMixin
from .providers import Bark, EmailService, MessagingProvider, Pushdeer, Pushplus, Serverchan, Telegram

__all__ = (
    'Notifier',
    'MessageNotifier',
    'EmailNotifier',
    'ServerchanNotifier',
    'PushdeerNotifier',
    'PushplusNotifier',
    'TelegramNotifier',
    'BarkNotifier',
)

BEGAN_MESSAGE_TITLE: Final[str] = '{{ event.data.user_info.name }} 開播啦'
ENDED_MESSAGE_TITLE: Final[str] = '{{ event.data.user_info.name }} 下播了'
SPACE_MESSAGE_TITLE: Final[str] = '空間不足！'
ERROR_MESSAGE_TITLE: Final[str] = '出錯了~'

_TEMPLATE_NAMES: Dict[str, Tuple[str, str]] = {
    'began': (BEGAN_MESSAGE_TITLE, 'live-began'),
    'ended': (ENDED_MESSAGE_TITLE, 'live-ended'),
    'space': (SPACE_MESSAGE_TITLE, 'space-no-enough'),
    'error': (ERROR_MESSAGE_TITLE, 'error'),
}
_TYPE_DIR_EXT: Dict[str, Tuple[str, str]] = {
    'markdown': ('markdown', 'md'),
    'html': ('html', 'html'),
}


class Notifier(SwitchableMixin, ABC):
    def __init__(
        self,
        *,
        notify_began: bool = False,
        notify_ended: bool = False,
        notify_space: bool = False,
        notify_error: bool = False,
        began_message_type: MessageType = 'text',
        began_message_title: str = '',
        began_message_content: str = '',
        ended_message_type: MessageType = 'text',
        ended_message_title: str = '',
        ended_message_content: str = '',
        space_message_type: MessageType = 'text',
        space_message_title: str = '',
        space_message_content: str = '',
        error_message_type: MessageType = 'text',
        error_message_title: str = '',
        error_message_content: str = '',
    ) -> None:
        super().__init__()
        self._liquid_env = Environment()
        self._liquid_env.add_filter('intcomma', math_filter(humanize.intcomma))
        self._liquid_env.add_filter('naturalsize', math_filter(humanize.naturalsize))
        self._liquid_env.add_filter(
            'datetimestring', math_filter(lambda n: datetime.fromtimestamp(n).isoformat())
        )
        self.notify_began = notify_began
        self.notify_ended = notify_ended
        self.notify_space = notify_space
        self.notify_error = notify_error
        self.began_message_type = began_message_type
        self.began_message_title = began_message_title
        self.began_message_content = began_message_content
        self.ended_message_type = ended_message_type
        self.ended_message_title = ended_message_title
        self.ended_message_content = ended_message_content
        self.space_message_type = space_message_type
        self.space_message_title = space_message_title
        self.space_message_content = space_message_content
        self.error_message_type = error_message_type
        self.error_message_title = error_message_title
        self.error_message_content = error_message_content

    def _do_enable(self) -> None:
        self._event_subscription = EventCenter.get_instance().events.subscribe(self._on_event)
        self._exc_subscription = ExceptionCenter.get_instance().exceptions.subscribe(self._on_exception)

    def _do_disable(self) -> None:
        self._event_subscription.dispose()
        self._exc_subscription.dispose()

    def _on_event(self, event: Event) -> None:
        if isinstance(event, LiveBeganEvent) and self._should_notify_live_began(event):
            self._notify_live_began(event)
        elif isinstance(event, LiveEndedEvent) and self._should_notify_live_ended(event):
            self._notify_live_ended(event)
        elif isinstance(event, SpaceNoEnoughEvent) and self._should_notify_space_no_enough(event):
            self._notify_space_no_enough(event)

    def _on_exception(self, exc: BaseException) -> None:
        if self._should_notify_exception(exc):
            self._notify_exception(Error.from_data(ErrorData.from_exc(exc)))

    def _should_notify_live_began(self, event: LiveBeganEvent) -> bool:
        return self.notify_began

    def _should_notify_live_ended(self, event: LiveEndedEvent) -> bool:
        return self.notify_ended

    def _should_notify_space_no_enough(self, event: SpaceNoEnoughEvent) -> bool:
        return self.notify_space

    def _should_notify_exception(self, exc: BaseException) -> bool:
        return self.notify_error

    @abstractmethod
    def _notify_live_began(self, event: LiveBeganEvent) -> None: ...
    @abstractmethod
    def _notify_live_ended(self, event: LiveEndedEvent) -> None: ...
    @abstractmethod
    def _notify_space_no_enough(self, event: SpaceNoEnoughEvent) -> None: ...
    @abstractmethod
    def _notify_exception(self, event: Error) -> None: ...
    @abstractmethod
    def _make_began_message(self, event: LiveBeganEvent) -> Tuple[str, str]: ...
    @abstractmethod
    def _make_ended_message(self, event: LiveEndedEvent) -> Tuple[str, str]: ...
    @abstractmethod
    def _make_space_message(self, event: SpaceNoEnoughEvent) -> Tuple[str, str]: ...
    @abstractmethod
    def _make_error_message(self, event: Error) -> Tuple[str, str]: ...


class MessageNotifier(Notifier, ABC):
    provider: MessagingProvider
    _display_name: str = ''
    _forced_template_type: Optional[MessageType] = None

    def _do_enable(self) -> None:
        super()._do_enable()
        if self._display_name:
            logger.debug(f'Enabled {self._display_name} notifier')

    def _do_disable(self) -> None:
        super()._do_disable()
        if self._display_name:
            logger.debug(f'Disabled {self._display_name} notifier')

    def _notify_live_began(self, event: LiveBeganEvent) -> None:
        self._send_message(*self._make_began_message(event), self.began_message_type)

    def _notify_live_ended(self, event: LiveEndedEvent) -> None:
        self._send_message(*self._make_ended_message(event), self.ended_message_type)

    def _notify_space_no_enough(self, event: SpaceNoEnoughEvent) -> None:
        self._send_message(*self._make_space_message(event), self.space_message_type)

    def _notify_exception(self, event: Error) -> None:
        self._send_message(*self._make_error_message(event), self.error_message_type)

    def _render_message(self, kind: str, event: Any, fallback_title: str) -> Tuple[str, str]:
        env = os.environ.copy()
        event_dict = attr.asdict(event)
        try:
            title_tpl = getattr(self, f'_get_{kind}_message_title')()
            content_tpl = getattr(self, f'_get_{kind}_message_content')()
            title = self._liquid_env.from_string(title_tpl).render(event=event_dict, env=env)
            content = self._liquid_env.from_string(content_tpl).render(event=event_dict, env=env)
        except Exception as e:
            logger.warning(f'Failed to render {kind} message template: {repr(e)}')
            return fallback_title, format_exception(e)
        return title, content

    def _make_began_message(self, event: LiveBeganEvent) -> Tuple[str, str]:
        return self._render_message('began', event, f'{event.data.user_info.name} 開播啦')

    def _make_ended_message(self, event: LiveEndedEvent) -> Tuple[str, str]:
        return self._render_message('ended', event, f'{event.data.user_info.name} 下播了')

    def _make_space_message(self, event: SpaceNoEnoughEvent) -> Tuple[str, str]:
        return self._render_message('space', event, '空間不足！')

    def _make_error_message(self, event: Error) -> Tuple[str, str]:
        return self._render_message('error', event, '出錯了~')

    def _send_message(self, title: str, content: str, msg_type: MessageType) -> None:
        asyncio.create_task(self._send_message_async(title, content, msg_type))

    async def _send_message_async(self, title: str, content: str, msg_type: MessageType) -> None:
        try:
            async for attempt in AsyncRetrying(
                reraise=True,
                stop=stop_after_delay(300),
                wait=wait_exponential(multiplier=0.1, max=10),
                retry=retry_if_exception(lambda e: not isinstance(e, ValueError)),
            ):
                with attempt:
                    await self.provider.send_message(title, content, msg_type)
        except Exception as e:
            logger.warning(f'Failed to send a message via {self.provider.__class__.__name__}: {repr(e)}')

    def _get_message_title(self, kind: str) -> str:
        return getattr(self, f'{kind}_message_title') or _TEMPLATE_NAMES[kind][0]

    def _get_message_content(self, kind: str, msg_type: Optional[MessageType] = None) -> str:
        custom: str = getattr(self, f'{kind}_message_content')
        if custom:
            return custom
        mt = self._forced_template_type or msg_type or getattr(self, f'{kind}_message_type')
        subdir, ext = _TYPE_DIR_EXT.get(mt, ('text', 'txt'))
        relpath = f'../data/message_templates/{subdir}/{_TEMPLATE_NAMES[kind][1]}.{ext}'
        return resource_string(__name__, relpath).decode('utf-8')

    def _get_began_message_title(self) -> str:
        return self._get_message_title('began')

    def _get_began_message_content(self, msg_type: Optional[MessageType] = None) -> str:
        return self._get_message_content('began', msg_type)

    def _get_ended_message_title(self) -> str:
        return self._get_message_title('ended')

    def _get_ended_message_content(self, msg_type: Optional[MessageType] = None) -> str:
        return self._get_message_content('ended', msg_type)

    def _get_space_message_title(self) -> str:
        return self._get_message_title('space')

    def _get_space_message_content(self, msg_type: Optional[MessageType] = None) -> str:
        return self._get_message_content('space', msg_type)

    def _get_error_message_title(self) -> str:
        return self._get_message_title('error')

    def _get_error_message_content(self, msg_type: Optional[MessageType] = None) -> str:
        return self._get_message_content('error', msg_type)


class EmailNotifier(MessageNotifier):
    provider = EmailService.get_instance()
    _display_name = 'Email'


class ServerchanNotifier(MessageNotifier):
    provider = Serverchan.get_instance()
    _display_name = 'Serverchan'


class PushdeerNotifier(MessageNotifier):
    provider = Pushdeer.get_instance()
    _display_name = 'Pushdeer'


class PushplusNotifier(MessageNotifier):
    provider = Pushplus.get_instance()
    _display_name = 'Pushplus'


class TelegramNotifier(MessageNotifier):
    provider = Telegram.get_instance()
    _display_name = 'Telegram'
    _forced_template_type = 'text'


class BarkNotifier(MessageNotifier):
    provider = Bark.get_instance()
    _display_name = 'Bark'
