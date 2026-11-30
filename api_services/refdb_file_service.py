#########################
# Refdb File Service - 参考数据文件（HMDB 的 XML、KEGG 的通路图）在磁盘上的定位（HMDB / KEGG 共用）
# 职责: 拼 {refdb.data_root}/<数据集>-<版本>/<rel_path> 并防穿越、异步 stat、统一"文件缺失"的失败口径
# 说明: version / rel_path 来自参考库，请求只能选"哪一行"，影响不了路径本身；两段在导入时校验过，
#       这里再校验一次：库被手工改过也越不出根目录
#########################
from __future__ import annotations

import asyncio
import os
import stat
from pathlib import Path

from fastapi import HTTPException

from exceptions.common_exceptions import internal_server_error_exception
from models.refdb_base import is_safe_rel_path, is_safe_version, version_dir_name
from tools.logger import get_logger

logger = get_logger("api_services.refdb_file")


def build_data_file_path(
    root: Path,
    dataset: str,
    version: str,
    rel_path: str,
    expected_filename: str | None = None,
) -> Path:
    """拼 {root}/<数据集>-<版本>/<rel_path>；version / rel_path 不安全（或文件名不是 expected_filename）时抛 ValueError"""
    if not is_safe_version(version):
        raise ValueError(f"unsafe {dataset} version: {version!r}")
    if not is_safe_rel_path(rel_path, expected_filename):
        raise ValueError(f"unsafe {dataset} rel_path: {rel_path!r}")
    return root / version_dir_name(dataset, version) / rel_path


async def stat_data_file(path: Path, *, missing: HTTPException, what: str, detail: str) -> os.stat_result:
    """在线程里 stat（不阻塞事件循环），结果交给 FileResponse 复用（免二次 stat）

    - 文件不存在 / 不是普通文件 → missing（404）+ ERROR 日志（数据没拷全，或版本目录与库里 version 不一致）
    - 其它 IO 错误（权限等）→ 500
    """
    try:
        stat_result = await asyncio.to_thread(os.stat, path)
    except (FileNotFoundError, NotADirectoryError) as exc:
        logger.error("%s missing on disk %s path=%s", what, detail, path)
        raise missing from exc
    except OSError as exc:
        logger.error("%s stat failed %s path=%s: %s", what, detail, path, exc)
        raise internal_server_error_exception from exc
    if not stat.S_ISREG(stat_result.st_mode):
        logger.error("%s is not a regular file %s path=%s", what, detail, path)
        raise missing
    return stat_result
