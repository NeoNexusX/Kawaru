#########################
# HMDB Service - HMDB 代谢物 XML 查询
# 职责: 查索引（hmdb_release + hmdb_metabolite）→ 拼本地磁盘路径 → 确认文件存在
# 说明:
#   - 全部只读；与 SI 注释库（annotation_service）相互独立
#   - 路径三段：根目录来自配置 storage.hmdb_xml_root，version / rel_path 来自库；
#     请求只能通过 accession 选"哪一行"，影响不了路径本身
#   - 文件发送交给接口层的 FileResponse（分块读盘流式发送，最大 9 MB 的 XML 也不整读进内存）
#########################
from __future__ import annotations

import asyncio
import os
import stat
from dataclasses import dataclass
from pathlib import Path

from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from boot.config import get_config
from exceptions.common_exceptions import internal_server_error_exception
from exceptions.hmdb_exceptions import (
    hmdb_index_not_loaded_exception,
    hmdb_metabolite_not_found_exception,
    hmdb_storage_not_configured_exception,
    hmdb_xml_missing_exception,
)
from models.hmdb_models import (
    HmdbMetaboliteInDB,
    HmdbReleaseInDB,
    is_safe_rel_path,
    is_safe_version,
)
from tools.logger import get_logger

logger = get_logger("api_services.hmdb")


@dataclass(frozen=True)
class HmdbXmlFile:
    """一次 XML 查询的解析结果：stat 结果交给 FileResponse 复用（免二次 stat）"""

    accession: str
    version: str
    path: Path
    stat_result: os.stat_result


def get_hmdb_xml_root() -> str | None:
    """HMDB 数据根目录：唯一来源是配置 storage.hmdb_xml_root（空白视为未配置）。"""
    return (get_config().storage.hmdb_xml_root or "").strip() or None


def build_hmdb_xml_path(root: str, version: str, rel_path: str) -> Path:
    """拼 XML 路径 {root}/{version}/{rel_path}；version / rel_path 不安全时抛 ValueError。

    两段在导入时已校验过，这里再校验一次：库被手工改过也越不出根目录。
    """
    if not is_safe_version(version):
        raise ValueError(f"unsafe hmdb version: {version!r}")
    if not is_safe_rel_path(rel_path):
        raise ValueError(f"unsafe hmdb rel_path: {rel_path!r}")
    return Path(root) / version / rel_path


async def get_current_release(session: AsyncSession) -> HmdbReleaseInDB | None:
    """当前生效的数据版本（表内恒为单行，防御性地取最近导入的一行）；未导入返回 None。"""
    result = await session.exec(
        select(HmdbReleaseInDB)
        .order_by(col(HmdbReleaseInDB.imported_at).desc())  # pylint: disable=no-member
        .limit(1)
    )
    return result.first()


async def get_metabolite_rel_path(session: AsyncSession, accession: str) -> str | None:
    """按主 accession 取 rel_path（主键点查）；不存在返回 None。"""
    result = await session.exec(
        select(HmdbMetaboliteInDB.rel_path).where(col(HmdbMetaboliteInDB.accession) == accession)
    )
    return result.first()


async def resolve_metabolite_xml(session: AsyncSession, accession: str) -> HmdbXmlFile:
    """已规范化的 accession → 磁盘上的 XML 文件。

    失败口径：
    - 根目录未配置 / 索引未导入 → 503（部署未完成，与"条目不存在"区分开）
    - 索引里没有该 accession → 404
    - 索引里有、磁盘上没有 → 404 + ERROR 日志（XML 没拷全，或版本目录名与库里 version 不一致）
    - 路径不安全 / 其它 IO 错误 → 500
    """
    root = get_hmdb_xml_root()
    if root is None:
        raise hmdb_storage_not_configured_exception

    # 两次查询在同一个事务快照里（InnoDB 默认 REPEATABLE READ），而导入工具在单事务里
    # 同时替换版本号与索引，所以这里不会读到"新索引 + 旧版本号"的组合
    release = await get_current_release(session)
    if release is None:
        raise hmdb_index_not_loaded_exception
    version = release.version

    rel_path = await get_metabolite_rel_path(session, accession)
    if rel_path is None:
        raise hmdb_metabolite_not_found_exception

    try:
        path = build_hmdb_xml_path(root, version, rel_path)
    except ValueError as exc:
        logger.error("hmdb xml path rejected accession=%s: %s", accession, exc)
        raise internal_server_error_exception from exc

    try:
        stat_result = await asyncio.to_thread(os.stat, path)
    except (FileNotFoundError, NotADirectoryError) as exc:
        logger.error("hmdb xml missing on disk accession=%s version=%s path=%s", accession, version, path)
        raise hmdb_xml_missing_exception from exc
    except OSError as exc:
        logger.error("hmdb xml stat failed accession=%s path=%s: %s", accession, path, exc)
        raise internal_server_error_exception from exc

    if not stat.S_ISREG(stat_result.st_mode):
        logger.error("hmdb xml is not a regular file accession=%s path=%s", accession, path)
        raise hmdb_xml_missing_exception

    return HmdbXmlFile(accession=accession, version=version, path=path, stat_result=stat_result)
