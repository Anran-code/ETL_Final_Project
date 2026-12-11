"""Local-only FastAPI application. Start with python -m app.server."""
import argparse
import asyncio
import json
import os
from contextlib import asynccontextmanager
from pathlib import Path
from urllib.parse import urlsplit, urlencode

from fastapi import FastAPI, Request
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from app.engines import ExternalEngine, RelationalEngine, SparkEngine
from app.history import read_history
from app.service import ENGINES, QueryService
from contracts.queries import CATALOG

STATIC = Path(__file__).with_name('static')


def configured_service():
    snapshot_id = os.getenv('APP_SNAPSHOT_ID', 'fixture-a-v1')
    timeout_s = float(os.getenv('APP_TIMEOUT_S', '30'))
    engines = {}
    if os.getenv('APP_RELATIONAL_ENABLED', '1') == '1':
        engines['relational'] = RelationalEngine(snapshot_id, max(1, int(timeout_s * 1000)))
    if os.getenv('APP_SPARK_WAREHOUSE'):
        engines['spark'] = SparkEngine(snapshot_id, os.environ['APP_SPARK_WAREHOUSE'],
                                       os.getenv('APP_SPARK_MASTER', 'local[2]'),
                                       os.getenv('APP_SPARK_LAYOUT', 'baseline'))
    if os.getenv('APP_GRAPH_FACTORY'):
        engines['graph'] = ExternalEngine(os.environ['APP_GRAPH_FACTORY'], snapshot_id, int(timeout_s * 1000))
    return QueryService(engines, snapshot_id, dataset_kind=os.getenv('APP_DATASET_KIND', 'unverified'),
                        timeout_s=timeout_s)


def create_app(service=None):
    service = service or configured_service()
    people_gate = asyncio.Lock()

    @asynccontextmanager
    async def lifespan(_):
        yield
        await asyncio.to_thread(service.close)

    api = FastAPI(title='电影数据仓库 · 统一查询服务', version='1.0', lifespan=lifespan,
                  docs_url=None, redoc_url=None)
    api.state.service = service

    @api.middleware('http')
    async def response_headers(request, call_next):
        response = await call_next(request)
        response.headers['X-Content-Type-Options'] = 'nosniff'
        response.headers['Cache-Control'] = 'no-store'
        response.headers['Content-Security-Policy'] = "default-src 'self'; style-src 'self'; script-src 'self'; object-src 'none'; frame-ancestors 'none'"
        return response

    @api.get('/')
    async def index():
        return FileResponse(STATIC / 'index.html')

    @api.get('/docs', include_in_schema=False)
    async def api_docs():
        return FileResponse(STATIC / 'docs.html')

    @api.get('/api/catalog')
    async def catalog():
        return CATALOG

    @api.get('/api/config')
    async def configuration():
        browser_url = None
        try:
            parsed = urlsplit(os.getenv('APP_GRAPH_BROWSER_URL', ''))
            if (parsed.scheme in ('http', 'https') and parsed.hostname and not parsed.username
                    and not parsed.password and parsed.path in ('', '/') and not parsed.query and not parsed.fragment):
                browser_url = f'{parsed.scheme}://{parsed.netloc}/?' + urlencode({'snapshot_id':service.snapshot_id})
        except ValueError:
            pass
        return dict(snapshot_id=service.snapshot_id, dataset_kind=service.dataset_kind,
                    graph_browser_url=browser_url,
                    max_limit=service.max_limit, timeout_s=service.timeout_s,
                    engines=[dict(engine=name, configured=name in service.engines) for name in ENGINES])

    @api.get('/api/health')
    async def health():
        return dict(status='ok', detail='服务在线；引擎连接状态以实际查询为准')

    @api.get('/api/benchmark')
    async def benchmark():
        return await asyncio.to_thread(read_history, os.getenv('APP_BENCHMARK_REPORT'))

    @api.get('/api/people')
    async def people(q: str = '', role: str = 'actor', snapshot_id: str = ''):
        from app.people import search_people
        q = q.strip()
        if not 2 <= len(q) <= 100 or role not in ('actor', 'director'):
            return JSONResponse(status_code=400, content=dict(error=dict(code='INVALID_PARAMS', message='姓名请输入 2–100 个字符，角色为 actor 或 director')))
        if (snapshot_id or service.snapshot_id) != service.snapshot_id:
            return JSONResponse(status_code=400, content=dict(error=dict(code='SNAPSHOT_NOT_FOUND', message='姓名检索仅使用当前服务快照')))
        if 'relational' not in service.engines:
            return JSONResponse(status_code=503, content=dict(error=dict(code='ENGINE_NOT_CONFIGURED', message='姓名检索需要关系型仓库')))
        if people_gate.locked():
            return JSONResponse(status_code=503, content=dict(error=dict(code='ENGINE_BUSY', message='姓名检索正在执行，请稍后重试')))
        async with people_gate:
            try:
                return await asyncio.to_thread(search_people, service.snapshot_id, q, role)
            except Exception:
                return JSONResponse(status_code=503, content=dict(error=dict(code='ENGINE_UNAVAILABLE', message='姓名检索暂不可用，请检查仓库是否已装载当前快照')))

    @api.post('/api/query')
    async def query(request: Request):
        try:
            # Bound actual streamed bytes, including requests without Content-Length.
            body = bytearray()
            async for chunk in request.stream():
                body.extend(chunk)
                if len(body) > 65536:
                    return JSONResponse(status_code=413, content=dict(error=dict(code='INVALID_PARAMS', message='请求过大')))
            payload = json.loads(body)
            return await service.execute(payload)
        except (ValueError, TypeError, OverflowError) as error:
            message = '查询参数或 JSON 格式无效' if isinstance(error, (json.JSONDecodeError, TypeError, OverflowError)) else str(error)
            return JSONResponse(status_code=400, content=dict(error=dict(code='INVALID_PARAMS', message=message)))

    api.mount('/static', StaticFiles(directory=STATIC), name='static')
    return api


def main():
    import uvicorn
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=8000)
    args = parser.parse_args()
    uvicorn.run(create_app(), host=args.host, port=args.port)


if __name__ == '__main__':
    main()
