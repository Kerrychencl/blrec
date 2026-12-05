import asyncio
import json
import logging
from typing import Any, Callable

from fastapi import APIRouter, WebSocket, WebSocketDisconnect
from loguru import logger
from reactivex import Observable
from websockets.exceptions import ConnectionClosed

from ...application import Application
from ...event import EventCenter
from ...exception import ExceptionCenter, format_exception

logging.getLogger('websockets').setLevel(logging.WARNING)

app: Application = None  # type: ignore  # bypass flake8 F821
router = APIRouter(tags=['websockets'])


async def _stream_ws(
    websocket: WebSocket, label: str, observable: Observable[Any], serialize: Callable[[Any], str]
) -> None:
    await websocket.accept()
    logger.debug(f'{label} websocket accepted')
    future: asyncio.Future[None] = asyncio.Future()

    async def send(item: Any) -> None:
        try:
            await websocket.send_text(serialize(item))
        except (WebSocketDisconnect, ConnectionClosed) as e:
            logger.debug(f'{label} websocket closed: {repr(e)}')
            subscription.dispose()
            if not future.done():
                future.set_result(None)
        except Exception as e:
            logger.error(f'Error occurred on {label.lower()} websocket: {repr(e)}')
            subscription.dispose()
            if not future.done():
                future.set_exception(e)

    subscription = observable.subscribe(lambda item: asyncio.create_task(send(item)))
    await future


@router.websocket('/ws/v1/events')
async def receive_events(websocket: WebSocket) -> None:
    await _stream_ws(
        websocket, 'Events', EventCenter.get_instance().events,
        lambda ev: json.dumps(ev.asdict(), ensure_ascii=False),
    )


@router.websocket('/ws/v1/exceptions')
async def receive_exception(websocket: WebSocket) -> None:
    await _stream_ws(websocket, 'Exceptions', ExceptionCenter.get_instance().exceptions, format_exception)
