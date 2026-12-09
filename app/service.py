"""Bounded adapter dispatch, safe responses and explicit cross-engine comparisons."""
import asyncio
import math
import re
from copy import deepcopy
from threading import Event, Lock, Thread

from benchmarks.results import canonical, normalized_rows
from contracts.queries import QUERIES, check_snapshot_id, validate_params

ENGINES = ('relational', 'spark', 'graph')
MESSAGES = {
    'ENGINE_NOT_CONFIGURED': '引擎尚未配置',
    'ENGINE_UNAVAILABLE': '无法连接引擎，或运行环境尚未就绪',
    'ENGINE_BUSY': '上一次调用尚未结束，请稍后重试',
    'QUERY_TIMEOUT': '查询超时，已请求取消执行',
    'SNAPSHOT_NOT_FOUND': '引擎中未发布所请求的快照',
    'SNAPSHOT_MISMATCH': '引擎返回的快照身份与请求不一致',
    'INVALID_ENGINE_RESPONSE': '引擎响应不符合查询契约',
    'INVALID_PARAMS': '查询参数无效',
    'INTERNAL_ERROR': '引擎未能完成查询',
}


def failure(engine, query_id, snapshot_id, code):
    return dict(engine=engine, query_id=query_id, snapshot_id=snapshot_id, schema_version=None,
                status='timeout' if code == 'QUERY_TIMEOUT' else 'error', columns=[], rows=[],
                row_count=0, truncated=False, execution_ms=None, coverage={},
                source_manifest_sha256=None, error=dict(code=code, message=MESSAGES[code]))


def checked_reply(reply, engine, query_id, snapshot_id, limit):
    """Treat adapter output as untrusted; errors never pass through engine diagnostics."""
    result = deepcopy(reply.result)
    if result.get('snapshot_id') != snapshot_id:
        return failure(engine, query_id, snapshot_id, 'SNAPSHOT_MISMATCH')
    if result.get('engine') != engine or result.get('query_id') != query_id:
        raise ValueError('Response identity')
    if result.get('status') in ('error', 'timeout'):
        code = (result.get('error') or {}).get('code', 'INTERNAL_ERROR')
        return failure(engine, query_id, snapshot_id, code if code in MESSAGES else 'INTERNAL_ERROR')
    receipt = reply.receipt or {}
    if receipt.get('snapshot_id') != snapshot_id:
        return failure(engine, query_id, snapshot_id, 'SNAPSHOT_MISMATCH')
    digest = receipt.get('source_manifest_sha256')
    if not isinstance(digest, str) or not re.fullmatch('[a-f0-9]{64}', digest):
        raise ValueError('Missing source manifest hash')
    if (result.get('status') != 'ok' or result.get('error') is not None
            or not isinstance(result.get('schema_version'), str)
            or result['schema_version'] != receipt.get('schema_version')
            or result.get('columns') != QUERIES[query_id]['columns']):
        raise ValueError('Response contract')
    elapsed = result.get('execution_ms')
    if type(elapsed) not in (int, float) or not math.isfinite(elapsed) or elapsed < 0:
        raise ValueError('Invalid timing')
    rows = result.get('rows')
    if (not isinstance(rows, list) or type(result.get('row_count')) is not int
            or result['row_count'] != len(rows) or len(rows) > limit
            or type(result.get('truncated')) is not bool):
        raise ValueError('Invalid row count')
    for row_index, row in enumerate(rows):
        if not isinstance(row, (list, tuple)) or len(row) != len(result['columns']):
            raise ValueError('Invalid row shape')
        row = rows[row_index] = list(row)
        for column_index, (column, value) in enumerate(zip(result['columns'], row)):
            if column.endswith('_count'):
                if type(value) is not int or value < 0:
                    raise ValueError('Count must be an integer')
            elif column in ('release_year', 'release_month', 'quarter', 'weekday'):
                if type(value) is not int:
                    raise ValueError('Calendar field must be an integer')
            elif column == 'average_score':
                if value is not None:
                    if type(value) not in (int, float, str) or not math.isfinite(float(value)):
                        raise ValueError('Invalid average')
                    row[column_index] = float(value)
            elif value is not None and not isinstance(value, str):
                raise ValueError('Invalid text field')
    coverage = result.get('coverage')
    if (not isinstance(coverage, dict) or set(coverage) != set(QUERIES[query_id]['coverage'])
            or any(type(v) is not int or v < 0 for v in coverage.values())):
        raise ValueError('Invalid coverage')
    result['source_manifest_sha256'] = digest
    # Strip unexpected engine fields so no connection metadata reaches the browser.
    return {key: result[key] for key in failure(engine, query_id, snapshot_id, 'INTERNAL_ERROR')}


def compare_results(results):
    good = [r for r in results if r['status'] == 'ok']
    if any((r['error'] or {}).get('code') == 'SNAPSHOT_MISMATCH' for r in results):
        return dict(status='snapshot_mismatch', message='快照身份不同，不能比较结果或耗时', details=[])
    if len(good) < 2:
        return dict(status='insufficient', message='成功引擎不足两个，尚未验证跨引擎一致性', details=[])
    if len({(r['source_manifest_sha256'], r['schema_version']) for r in good}) != 1:
        return dict(status='snapshot_mismatch', message='源 manifest 或 Schema 版本不同，不能比较结果或耗时', details=[])
    first, details = good[0], []
    for other in good[1:]:
        for field in ('columns', 'coverage', 'truncated', 'row_count'):
            if first[field] != other[field]:
                details.append(dict(engine=other['engine'], field=field))
        left = normalized_rows(first['query_id'], first['columns'], first['rows'])
        right = normalized_rows(other['query_id'], other['columns'], other['rows'])
        equal = len(left) == len(right)
        if equal:
            for a, b in zip(left, right):
                for column, x, y in zip(first['columns'], a, b):
                    if column == 'average_score' and x is not None and y is not None:
                        equal = equal and math.isclose(x, y, rel_tol=0, abs_tol=1e-6)
                    else:
                        equal = equal and canonical(x) == canonical(y)
        if not equal:
            details.append(dict(engine=other['engine'], field='rows'))
    if details:
        return dict(status='mismatch', message='返回结果存在差异，请分别检查各引擎结果', details=details)
    partial = len(good) < len(results)
    prefix = any(r['truncated'] for r in good)
    status = ('prefix_match' if prefix else 'match') + ('_partial' if partial else '')
    message = f'{len(good)} 个成功引擎的' + ('返回前缀一致，完整结果尚未验证' if prefix else '返回结果一致')
    if partial:
        message += '；其他引擎尚未成功'
    return dict(status=status, message=message, details=[])


class QueryService:
    def __init__(self, engines, snapshot_id, *, dataset_kind='unverified', timeout_s=30, max_limit=1000):
        self.snapshot_id = check_snapshot_id(snapshot_id)
        if set(engines) - set(ENGINES) or not 0 < timeout_s <= 300:
            raise ValueError('Invalid service configuration')
        if dataset_kind not in ('artificial', 'snapshot', 'unverified'):
            raise ValueError('Unknown dataset kind')
        self.engines, self.dataset_kind, self.timeout_s, self.max_limit = engines, dataset_kind, timeout_s, max_limit
        self.gates = {name: Lock() for name in engines}
        self.closed = False

    def validate_request(self, request):
        if not isinstance(request, dict) or request.keys() - {'query_id', 'params', 'snapshot_id', 'limit', 'engines'}:
            raise ValueError('请求字段无效')
        sid = check_snapshot_id(request.get('snapshot_id'))
        query_id = request.get('query_id')
        params = validate_params(query_id, request.get('params', {}), sid)
        limit = request.get('limit', 100)
        if type(limit) is not int or not 1 <= limit <= self.max_limit:
            raise ValueError(f'limit 必须为 1–{self.max_limit} 的整数')
        names = request.get('engines', list(ENGINES))
        if (not isinstance(names, list) or not names or any(not isinstance(n, str) or n not in ENGINES for n in names)
                or len(set(names)) != len(names)):
            raise ValueError('engines 必须为不重复的引擎名称列表')
        return query_id, params, sid, limit, names

    async def execute(self, request):
        query_id, params, snapshot_id, limit, names = self.validate_request(request)
        results = await asyncio.gather(*(self.invoke(n, query_id, params, snapshot_id, limit) for n in names))
        return dict(query_id=query_id, snapshot_id=snapshot_id, params=params, limit=limit,
                    dataset_kind=self.dataset_kind, results=results, comparison=compare_results(results))

    async def invoke(self, name, query_id, params, snapshot_id, limit):
        error = lambda code: failure(name, query_id, snapshot_id, code)
        if self.closed:
            return error('ENGINE_UNAVAILABLE')
        if snapshot_id != self.snapshot_id:
            return error('SNAPSHOT_NOT_FOUND')
        engine = self.engines.get(name)
        if engine is None:
            return error('ENGINE_NOT_CONFIGURED')
        gate = self.gates[name]
        if not gate.acquire(blocking=False):
            return error('ENGINE_BUSY')
        loop, pending = asyncio.get_running_loop(), asyncio.get_running_loop().create_future()
        cancel_guard, finished = Lock(), Event()

        def finish(result):
            if not pending.done():
                pending.set_result(result)

        def work():
            try:
                reply = engine.execute(query_id, deepcopy(params), snapshot_id, limit)
                try:
                    result = checked_reply(reply, name, query_id, snapshot_id, limit)
                except (ValueError, KeyError, TypeError, OverflowError, AttributeError):
                    result = error('INVALID_ENGINE_RESPONSE')
            except FileNotFoundError:
                result = error('SNAPSHOT_NOT_FOUND')
            except TimeoutError:
                result = error('QUERY_TIMEOUT')
            except (ConnectionError, ImportError):
                result = error('ENGINE_UNAVAILABLE')
            except Exception:
                result = error('INTERNAL_ERROR')
            with cancel_guard:
                if self.closed:
                    try:
                        engine.close()
                    except Exception:
                        pass
                finished.set()
                gate.release()
            try:
                loop.call_soon_threadsafe(finish, result)
            except RuntimeError:
                pass  # Caller/server shut down; the daemon worker still releases its gate.

        Thread(target=work, daemon=True).start()
        try:
            return await asyncio.wait_for(pending, self.timeout_s)
        except (asyncio.TimeoutError, asyncio.CancelledError) as exc:
            def cancel():
                with cancel_guard:
                    if not finished.is_set():
                        try:
                            engine.cancel()
                        except Exception:
                            pass
            Thread(target=cancel, daemon=True).start()
            if isinstance(exc, asyncio.CancelledError):
                raise
            return error('QUERY_TIMEOUT')

    def close(self):
        self.closed = True
        for name, engine in self.engines.items():
            if self.gates[name].acquire(blocking=False):
                try:
                    engine.close()
                except Exception:
                    pass
                finally:
                    self.gates[name].release()
            else:
                try:
                    engine.cancel()
                except Exception:
                    pass
