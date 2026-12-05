import os
from typing import Any, Optional, Tuple

from brotli_asgi import BrotliMiddleware
from fastapi import Depends, FastAPI, Request, status
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from pkg_resources import resource_filename
from pydantic import ValidationError
from starlette.responses import Response

from blrec.exception import ExistsError, ForbiddenError, NotFoundError
from blrec.path.helpers import create_file, file_exists
from blrec.setting import EnvSettings, Settings
from blrec.web.middlewares.base_herf import BaseHrefMiddleware
from blrec.web.middlewares.route_redirect import RouteRedirectMiddleware

from ..application import Application
from . import security
from .routers import application, settings, tasks, update, validation, websockets
from .schemas import ResponseMessage

_env_settings = EnvSettings()
_path = os.path.abspath(os.path.expanduser(_env_settings.settings_file))
if not file_exists(_path):
    create_file(_path)
_env_settings.settings_file = _path

_settings = Settings.load(_env_settings.settings_file)
_settings.update_from_env_settings(_env_settings)
app = Application(_settings)

if _env_settings.api_key is None:
    _dependencies = None
else:
    security.api_key = _env_settings.api_key
    _dependencies = [Depends(security.authenticate)]

api = FastAPI(
    title='Bilibili live streaming recorder web API',
    description='Web API to communicate with the backend application',
    version='v1',
    dependencies=_dependencies,
)
api.add_middleware(BaseHrefMiddleware)
api.add_middleware(BrotliMiddleware)
api.add_middleware(
    CORSMiddleware,
    allow_origins=['http://localhost:4200'],
    allow_credentials=True,
    allow_methods=['*'],
    allow_headers=['*'],
)
api.add_middleware(RouteRedirectMiddleware)


def _register_error_handler(exc_cls: Any, code: int) -> None:
    @api.exception_handler(exc_cls)
    async def _handler(request: Request, exc: Exception) -> JSONResponse:
        return JSONResponse(status_code=code, content=dict(ResponseMessage(code=code, message=str(exc))))


for _exc_cls, _code in (
    (NotFoundError, status.HTTP_404_NOT_FOUND),
    (ForbiddenError, status.HTTP_403_FORBIDDEN),
    (ExistsError, status.HTTP_409_CONFLICT),
    (ValidationError, status.HTTP_406_NOT_ACCEPTABLE),
):
    _register_error_handler(_exc_cls, _code)


@api.on_event('startup')
async def on_startup() -> None:
    await app.launch()


@api.on_event('shutdown')
async def on_shuntdown() -> None:
    _settings.dump()
    await app.exit()


for _mod in (tasks, settings, application, validation, websockets, update):
    _mod.app = app  # type: ignore[attr-defined]
    api.include_router(_mod.router)  # type: ignore[attr-defined]


class WebAppFiles(StaticFiles):
    def lookup_path(self, path: str) -> Tuple[str, Optional[os.stat_result]]:
        return super().lookup_path('index.html' if path == '404.html' else path)

    def file_response(self, full_path: str, *args: Any, **kwargs: Any) -> Response:
        response = super().file_response(full_path, *args, **kwargs)
        if full_path.endswith('.js') and response.media_type != 'application/javascript':
            response.media_type = 'application/javascript'
            headers = response.headers
            headers['content-type'] = 'application/javascript'
            response.raw_headers = headers.raw
            del response._headers
        return response


directory = resource_filename(__name__, '../data/webapp')
api.mount('/', WebAppFiles(directory=directory, html=True), name='webapp')
