import asyncio
import hashlib
import time
from abc import ABC
from datetime import datetime
from typing import Any, Dict, Final, List, Mapping, Optional
from urllib.parse import urlencode

import aiohttp
from loguru import logger
from tenacity import retry, stop_after_delay, wait_exponential

from . import wbi
from .exceptions import ApiRequestError
from .typing import JsonResponse, QualityNumber, ResponseData

__all__ = 'AppApi', 'WebApi'

BASE_HEADERS: Final = {
    'Accept-Encoding': 'gzip, deflate, br',
    'Accept-Language': 'zh-CN,zh;q=0.8,zh-TW;q=0.7,zh-HK;q=0.5,en;q=0.3,en-US;q=0.2',
    'Accept': 'application/json, text/plain, */*',
    'Cache-Control': 'no-cache',
    'Connection': 'keep-alive',
    'Origin': 'https://live.bilibili.com',
    'Pragma': 'no-cache',
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/136.0.0.0 Safari/537.36',
}


class BaseApi(ABC):
    def __init__(
        self,
        session: aiohttp.ClientSession,
        headers: Optional[Dict[str, str]] = None,
        *,
        room_id: Optional[int] = None,
    ):
        self._logger = logger.bind(room_id=room_id or '')
        self.base_api_urls: List[str] = ['https://api.bilibili.com']
        self.base_live_api_urls: List[str] = ['https://api.live.bilibili.com']
        self.base_play_info_api_urls: List[str] = ['https://api.live.bilibili.com']
        self._session = session
        self.headers = headers or {}
        self.timeout = 10

    @property
    def headers(self) -> Dict[str, str]:
        return self._headers

    @headers.setter
    def headers(self, value: Dict[str, str]) -> None:
        self._headers = {**BASE_HEADERS, **value}

    @staticmethod
    def _check_response(json_res: JsonResponse) -> None:
        if json_res['code'] != 0:
            raise ApiRequestError(
                json_res['code'], json_res.get('message') or json_res.get('msg') or ''
            )

    @retry(reraise=True, stop=stop_after_delay(5), wait=wait_exponential(0.1))
    async def _get_json_res(self, *args: Any, **kwds: Any) -> JsonResponse:
        should_check = kwds.pop('check_response', True)
        kwds = {'timeout': self.timeout, 'headers': self.headers, **kwds}
        async with self._session.get(*args, **kwds) as res:
            self._logger.trace('Request: {}', res.request_info)
            self._logger.trace('Response: {}', await res.text())
            try:
                json_res = await res.json()
            except aiohttp.ContentTypeError:
                self._logger.debug(f'Response text: {(await res.text())[:200]}')
                raise
            if should_check:
                self._check_response(json_res)
            return json_res

    async def _get_json(self, base_urls: List[str], path: str, *args: Any, **kwds: Any) -> JsonResponse:
        if not base_urls:
            raise ValueError('No base urls')
        exception = None
        for base_url in base_urls:
            url = base_url + path
            try:
                return await self._get_json_res(url, *args, **kwds)
            except Exception as exc:
                exception = exc
                self._logger.trace('Failed to get json from {}: {}', url, repr(exc))
        assert exception is not None
        raise exception

    async def _get_jsons_concurrently(
        self, base_urls: List[str], path: str, *args: Any, **kwds: Any
    ) -> List[JsonResponse]:
        if not base_urls:
            raise ValueError('No base urls')
        urls = [base_url + path for base_url in base_urls]
        results = await asyncio.gather(*(self._get_json_res(u, *args, **kwds) for u in urls), return_exceptions=True)
        exceptions, responses = [], []
        for idx, item in enumerate(results):
            if isinstance(item, Exception):
                self._logger.trace('Failed to get json from {}: {}', urls[idx], repr(item))
                exceptions.append(item)
            elif isinstance(item, dict):
                responses.append(item)
            else:
                self._logger.trace('{}', repr(item))
        if not responses:
            raise exceptions[0]
        return responses


class AppApi(BaseApi):
    _appkey = '1d8b6e7d45233436'
    _appsec = '560c52ccd288fed045859ed18bffd973'
    _app_headers = {
        'User-Agent': 'Mozilla/5.0 BiliDroid/6.64.0 (bbcallen@gmail.com) os/android model/Unknown mobi_app/android build/6640400 channel/bili innerVer/6640400 osVer/6.0.1 network/2',
        'Connection': 'Keep-Alive',
        'Accept-Encoding': 'gzip',
    }
    _COMMON_PARAMS: Final = {'build': '6640400', 'channel': 'bili', 'mobi_app': 'android', 'platform': 'android'}

    @property
    def headers(self) -> Dict[str, str]:
        return self._headers

    @headers.setter
    def headers(self, value: Dict[str, str]) -> None:
        self._headers = {**value, **self._app_headers}

    @classmethod
    def signed(cls, params: Mapping[str, Any]) -> Dict[str, Any]:
        if not isinstance(params, Mapping):
            raise ValueError(type(params))
        ordered = dict(sorted({**params, 'appkey': cls._appkey}.items()))
        ordered['sign'] = hashlib.md5((urlencode(ordered, doseq=True) + cls._appsec).encode()).hexdigest()
        return ordered

    def _app_params(self, extra: Dict[str, Any], *, with_device: bool = True) -> Dict[str, Any]:
        base: Dict[str, Any] = {**self._COMMON_PARAMS, 'ts': int(datetime.utcnow().timestamp()), **extra}
        if with_device:
            base.update(actionKey='appkey', device='android')
        return self.signed(base)

    async def get_room_play_infos(
        self, room_id: int, qn: QualityNumber = 10000, *, only_video: bool = False, only_audio: bool = False
    ) -> List[ResponseData]:
        params = self._app_params({
            'codec': '0,1', 'device_name': 'Unknown', 'disable_rcmd': '0', 'dolby': '1',
            'format': '0,1,2', 'free_type': '0', 'http': '1', 'mask': '0', 'need_hdr': '0',
            'no_playurl': '0', 'only_audio': '1' if only_audio else '0',
            'only_video': '1' if only_video else '0', 'play_type': '0', 'protocol': '0,1',
            'qn': qn, 'room_id': room_id,
        })
        res = await self._get_jsons_concurrently(
            self.base_play_info_api_urls, '/xlive/app-room/v2/index/getRoomPlayInfo', params=params
        )
        return [r['data'] for r in res]

    async def get_info_by_room(self, room_id: int) -> ResponseData:
        params = self._app_params({'room_id': room_id})
        return (await self._get_json(self.base_live_api_urls, '/xlive/app-room/v1/index/getInfoByRoom', params=params))['data']

    async def get_user_info(self, uid: int) -> ResponseData:
        params = self._app_params({'vmid': uid}, with_device=False)
        return (await self._get_json(['https://app.bilibili.com'], '/x/v2/space', params=params))['data']

    async def get_danmu_info(self, room_id: int) -> ResponseData:
        params = self._app_params({'room_id': room_id})
        return (await self._get_json(self.base_live_api_urls, '/xlive/app-room/v1/index/getDanmuInfo', params=params))['data']


class WebApi(BaseApi):
    _wbi_key = wbi.make_key(
        img_key='7cd084941338484aae1ad9425b84077c',
        sub_key='4932caff0ff746eab6f01bf08b70ac45',
    )
    _wbi_key_mtime = 0.0

    @retry(reraise=True, stop=stop_after_delay(20), wait=wait_exponential(0.1))
    async def _get_json_res(self, url: str, with_wbi: bool = False, *args: Any, **kwds: Any) -> JsonResponse:
        if with_wbi:
            query = wbi.build_query(
                self.__class__._wbi_key, int(datetime.now().timestamp()), list(kwds.pop('params').items())
            )
            url = f'{url}?{query}'
        try:
            return await super()._get_json_res(url, *args, **kwds)
        except ApiRequestError as e:
            if e.code == -352 and time.monotonic() - self.__class__._wbi_key_mtime > 60:
                await self._update_wbi_key()
            raise

    async def room_init(self, room_id: int) -> ResponseData:
        return (await self._get_json(self.base_live_api_urls, '/room/v1/Room/room_init', params={'id': room_id}))['data']

    async def get_room_play_infos(self, room_id: int, qn: QualityNumber = 10000) -> List[ResponseData]:
        params = {
            'room_id': room_id, 'protocol': '0,1', 'format': '0,1,2',
            'codec': '0,1', 'qn': qn, 'platform': 'web', 'ptype': 8,
        }
        res = await self._get_jsons_concurrently(
            self.base_play_info_api_urls, '/xlive/web-room/v2/index/getRoomPlayInfo', with_wbi=True, params=params
        )
        return [r['data'] for r in res]

    async def get_info_by_room(self, room_id: int) -> ResponseData:
        return (await self._get_json(
            self.base_live_api_urls, '/xlive/web-room/v1/index/getInfoByRoom', with_wbi=True, params={'room_id': room_id}
        ))['data']

    async def get_info(self, room_id: int) -> ResponseData:
        return (await self._get_json(self.base_live_api_urls, '/room/v1/Room/get_info', params={'room_id': room_id}))['data']

    async def get_timestamp(self) -> int:
        return (await self._get_json(self.base_live_api_urls, '/av/v1/Time/getTimestamp', params={'platform': 'pc'}))['data']['timestamp']

    async def get_user_info(self, uid: int) -> ResponseData:
        return (await self._get_json(self.base_api_urls, '/x/space/wbi/acc/info', with_wbi=True, params={'mid': uid}))['data']

    async def get_danmu_info(self, room_id: int) -> ResponseData:
        return (await self._get_json(
            self.base_live_api_urls, '/xlive/web-room/v1/index/getDanmuInfo', with_wbi=True, params={'id': room_id}
        ))['data']

    async def get_nav(self) -> ResponseData:
        return await self._get_json(self.base_api_urls, '/x/web-interface/nav', check_response=False)

    async def _update_wbi_key(self) -> None:
        wbi_img = (await self.get_nav())['data']['wbi_img']
        self.__class__._wbi_key = wbi.make_key(wbi.extract_key(wbi_img['img_url']), wbi.extract_key(wbi_img['sub_url']))
        self.__class__._wbi_key_mtime = time.monotonic()
