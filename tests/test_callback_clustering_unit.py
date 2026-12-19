"""聚类回调状态守卫的单元测试（无需数据库）。"""
from types import SimpleNamespace
from unittest.mock import AsyncMock

import api.callback_api as callback_api
from models.callback_models import ClusteringCallback
from models.processing_models import ProcessingStatus


async def test_late_clustering_failure_does_not_overwrite_completed(monkeypatch):
    """迟到的失败回调不能把已完成的聚类状态改回 FAILED。"""
    run = SimpleNamespace(
        id=1,
        status=ProcessingStatus.COMPLETED,
        clustering_status=ProcessingStatus.COMPLETED,
    )

    async def fake_get_process_run(*_args, **_kwargs):
        return run

    monkeypatch.setattr(callback_api, "get_process_run_by_id", fake_get_process_run)
    monkeypatch.setattr(callback_api, "run_is_deleting", lambda _status: False)
    mark = AsyncMock()
    monkeypatch.setattr(callback_api, "mark_clustering_run", mark)
    session = SimpleNamespace(commit=AsyncMock(), refresh=AsyncMock(), rollback=AsyncMock())

    result = await callback_api.clustering_callback(
        ClusteringCallback(run_id=1, is_success=False, error_message="late failure"),
        session,
    )

    assert result is run
    mark.assert_not_awaited()
    session.commit.assert_not_awaited()