import asyncio
import smtplib
import ssl
from abc import ABC, abstractmethod
from email.message import EmailMessage
from http.client import HTTPException
from typing import Any, Dict, Final, Tuple
from urllib.parse import urljoin

import aiohttp

from ..setting.typing import EmailMessageType, MessageType
from ..utils.patterns import Singleton

__all__ = (
    'MessagingProvider',
    'EmailService',
    'Serverchan',
    'Pushdeer',
    'Pushplus',
    'Telegram',
    'Bark',
)


async def _post_json(url: str, payload: Dict[str, Any]) -> Dict[str, Any]:
    async with aiohttp.ClientSession(raise_for_status=True) as session:
        async with session.post(url, json=payload) as res:
            return await res.json()


def _require(obj: Any, *fields: Tuple[str, str]) -> None:
    for attr_name, label in fields:
        if not getattr(obj, attr_name):
            raise ValueError(f'No {label} supplied')


class MessagingProvider(Singleton, ABC):
    def __init__(self) -> None:
        super().__init__()

    @abstractmethod
    async def send_message(self, title: str, content: str, msg_type: MessageType) -> None: ...


class EmailService(MessagingProvider):
    def __init__(
        self,
        src_addr: str = '',
        dst_addr: str = '',
        auth_code: str = '',
        smtp_host: str = 'smtp.163.com',
        smtp_port: int = 465,
    ) -> None:
        super().__init__()
        self.src_addr = src_addr
        self.dst_addr = dst_addr
        self.auth_code = auth_code
        self.smtp_host = smtp_host
        self.smtp_port = smtp_port

    async def send_message(self, subject: str, content: str, msg_type: MessageType) -> None:
        _require(
            self,
            ('src_addr', 'source email address'),
            ('dst_addr', 'destination email address'),
            ('auth_code', 'auth code'),
        )
        await asyncio.get_running_loop().run_in_executor(
            None, self._send_email, subject, content, msg_type
        )

    def _send_email(self, subject: str, content: str, msg_type: EmailMessageType) -> None:
        msg = EmailMessage()
        msg['Subject'] = subject
        msg['From'] = self.src_addr
        msg['To'] = self.dst_addr
        msg.set_content(content, subtype='html' if msg_type == 'html' else 'plain', charset='utf-8')
        try:
            with smtplib.SMTP_SSL(self.smtp_host, self.smtp_port) as smtp:
                smtp.login(self.src_addr, self.auth_code)
                smtp.send_message(msg, self.src_addr, self.dst_addr)
        except ssl.SSLError:
            with smtplib.SMTP(self.smtp_host, self.smtp_port) as smtp:
                smtp.starttls(context=ssl.create_default_context())
                smtp.login(self.src_addr, self.auth_code)
                smtp.send_message(msg, self.src_addr, self.dst_addr)


class Serverchan(MessagingProvider):
    def __init__(self, sendkey: str = '') -> None:
        super().__init__()
        self.sendkey = sendkey

    async def send_message(self, title: str, content: str, msg_type: MessageType) -> None:
        _require(self, ('sendkey', 'sendkey'))
        url = f'https://sctapi.ftqq.com/{self.sendkey}.send'
        async with aiohttp.ClientSession(raise_for_status=True) as session:
            async with session.post(url, data={'text': title, 'desp': content}):
                pass


class Pushdeer(MessagingProvider):
    _server: Final = 'https://api2.pushdeer.com'
    _endpoint: Final = '/message/push'

    def __init__(self, server: str = '', pushkey: str = '') -> None:
        super().__init__()
        self.server = server
        self.pushkey = pushkey

    async def send_message(self, title: str, content: str, msg_type: MessageType) -> None:
        _require(self, ('pushkey', 'pushkey'))
        url = urljoin(self.server or self._server, self._endpoint)
        res = await _post_json(url, {'pushkey': self.pushkey, 'text': title, 'desp': content, 'type': msg_type})
        if res['code'] != 0:
            raise HTTPException(res['code'], res['error'])


class Pushplus(MessagingProvider):
    url = 'http://www.pushplus.plus/send'

    def __init__(self, token: str = '', topic: str = '') -> None:
        super().__init__()
        self.token = token
        self.topic = topic

    async def send_message(self, title: str, content: str, msg_type: MessageType) -> None:
        _require(self, ('token', 'token'))
        res = await _post_json(
            self.url,
            {'title': title, 'content': content, 'token': self.token, 'topic': self.topic, 'template': msg_type},
        )
        if res['code'] != 200:
            raise HTTPException(res['code'], res['msg'])


class Telegram(MessagingProvider):
    _server: Final = 'https://api.telegram.org'

    def __init__(self, token: str = '', chatid: str = '', server: str = '') -> None:
        super().__init__()
        self.token = token
        self.chatid = chatid
        self.server = server

    async def send_message(self, title: str, content: str, msg_type: MessageType) -> None:
        _require(self, ('token', 'token'), ('chatid', 'chatid'))
        url = urljoin(self.server or self._server, f'/bot{self.token}/sendMessage')
        payload = {
            'chat_id': self.chatid,
            'text': title + '\n\n' + content,
            'parse_mode': 'MarkdownV2' if msg_type == 'markdown' else 'HTML',
            'disable_web_page_preview': True,
        }
        res = await _post_json(url, payload)
        if not res['ok']:
            raise HTTPException(res['result']['error_code'], res['result']['description'])


class Bark(MessagingProvider):
    _server: Final = 'https://api.day.app'
    _endpoint: Final = 'push'

    def __init__(self, server: str = '', pushkey: str = '') -> None:
        super().__init__()
        self.server = server if len(server) > 0 else self._server
        self.pushkey = pushkey

    async def send_message(self, title: str, content: str, msg_type: MessageType) -> None:
        _require(self, ('pushkey', 'pushkey'))
        if len(content.encode()) >= 4096:
            content = content.encode()[:4090].decode(errors='ignore') + ' ...'
        payload = {
            'title': title,
            'body': content,
            'device_key': self.pushkey,
            'badge': 1,
            'icon': 'https://raw.githubusercontent.com/acgnhiki/blrec/master/webapp/src/assets/icons/icon-72x72.png',
            'group': 'blrec',
        }
        res = await _post_json(urljoin(self.server, self._endpoint), payload)
        if res['code'] != 200:
            raise HTTPException(res['message'])
