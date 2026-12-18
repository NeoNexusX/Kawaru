"""zarr 元数据读取与矩阵大小计算的单元测试（无需真实 OSS/DB）。"""
import asyncio
from contextlib import asynccontextmanager

import pytest
from fastapi import HTTPException

import api_services.processing_service as processing_service
import storage.oss.oss_storage as oss_storage
from storage.oss.oss_storage import OssStorage


class _FakeError(Exception):
    def __init__(self, status_code=None, code=None):
        super().__init__(f"status={status_code} code={code}")
        self.status_code = status_code
        self.code = code


class _FakeClient:
    def __init__(self, response=None, error=None):
        self._response = response
        self._error = error

    async def get_object(self, _request):
        if self._error is not None:
            raise self._error
        return self._response


class _Body:
    def __init__(self, payload: bytes):
        self._payload = payload

    async def read(self):
        return self._payload


class _Response:
    def __init__(self, payload: bytes):
        self.body = _Body(payload)


def _fake_context(client):
    @asynccontextmanager
    async def _ctx():
        yield client
    return _ctx()


async def test_matrix_shape_from_axes(monkeypatch):
    shapes = {
        "processed/run_1.zarr/axes/coordinates/zarr.json": {"shape": [10]},
        "processed/run_1.zarr/axes/mz/zarr.json": {"shape": [20]},
    }

    async def fake_get_json_object(path):
        return shapes.get(path)

    monkeypatch.setattr(processing_service.OssStorage, "get_json_object", fake_get_json_object)
    assert await processing_service.get_zarr_matrix_shape("processed/run_1.zarr/") == (10, 20)


@pytest.mark.parametrize("bad", [None, {}, {"shape": []}, {"shape": ["10"]}, {"shape": [0]}])
async def test_matrix_shape_invalid_metadata_is_bad_request(monkeypatch, bad):
    async def fake_get_json_object(_path):
        return bad

    monkeypatch.setattr(processing_service.OssStorage, "get_json_object", fake_get_json_object)
    with pytest.raises(HTTPException) as exc_info:
        await processing_service.get_zarr_matrix_shape("processed/run_1.zarr")
    assert exc_info.value.status_code == 400


async def test_get_json_object_timeout_is_504(monkeypatch):
    async def fake_get(_path):
        raise asyncio.TimeoutError

    monkeypatch.setattr(oss_storage, "_get_json_object", fake_get)
    with pytest.raises(HTTPException) as exc_info:
        await OssStorage.get_json_object("k")
    assert exc_info.value.status_code == 504


@pytest.mark.parametrize("error, expected", [
    (_FakeError(status_code=404), None),
    (_FakeError(code="NoSuchKey"), None),
    (_FakeError(status_code=500), "raised"),
])
async def test_get_json_object_error_classification(monkeypatch, error, expected):
    monkeypatch.setattr(
        oss_storage, "create_oss_client_context",
        lambda: _fake_context(_FakeClient(error=error)),
    )
    if expected is None:
        assert await oss_storage._get_json_object("k") is None
    else:
        with pytest.raises(_FakeError):
            await oss_storage._get_json_object("k")


async def test_get_json_object_accepts_dict_and_rejects_non_dict(monkeypatch):
    def fake_ctx_factory():
        return _fake_context(_FakeClient(response=_Response(b'{"shape": [3]}')))

    monkeypatch.setattr(oss_storage, "create_oss_client_context", fake_ctx_factory)
    assert await oss_storage._get_json_object("k") == {"shape": [3]}

    monkeypatch.setattr(
        oss_storage, "create_oss_client_context",
        lambda: _fake_context(_FakeClient(response=_Response(b"[]"))),
    )
    assert await oss_storage._get_json_object("k") is None