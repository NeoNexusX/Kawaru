#########################
# HMDB Service - HMDB 代谢物 XML 查询
# 职责: 查参考库里的索引（hmdb_release + hmdb_metabolite）→ 拼本地磁盘路径 → 确认文件存在
# 说明:
#   - 全部只读；索引在独立参考库（RefdbSessionDep），与 SI 注释库（业务库）相互独立
#   - 路径 {refdb.data_root}/hmdb-{version}/{rel_path}：根目录来自配置，version / rel_path 来自库，
#     请求只能通过 accession 选"哪一行"，影响不了路径本身（拼接、防穿越与 stat 见 refdb_file_service）
#   - 文件发送交给接口层的 FileResponse（分块读盘流式发送，最大 9 MB 的 XML 也不整读进内存）
#########################
from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from api_services.refdb_file_service import build_data_file_path, stat_data_file
from database.refdb import refdb_data_root, translate_missing_refdb
from exceptions.common_exceptions import internal_server_error_exception
from exceptions.hmdb_exceptions import (
    hmdb_index_not_loaded_exception,
    hmdb_metabolite_not_found_exception,
    hmdb_storage_not_configured_exception,
    hmdb_xml_missing_exception,
)
from models.hmdb_models import HmdbMetaboliteInDB, HmdbReleaseInDB
from tools.logger import get_logger

logger = get_logger("api_services.hmdb")

HMDB_DATASET = "hmdb"


@dataclass(frozen=True)
class HmdbXmlFile:
    """一次 XML 查询的解析结果：stat 结果交给 FileResponse 复用（免二次 stat）"""

    accession: str
    version: str
    path: Path
    stat_result: os.stat_result


async def get_release_and_rel_path(session: AsyncSession, accession: str) -> tuple[str, str | None] | None:
    """一条语句取 (当前版本, 该 accession 的 rel_path)：索引未导入返回 None；条目不存在时 rel_path 为 None

    release LEFT JOIN metabolite（主键点查）：一次往返；单条语句只读一份数据，导入原子切换前后
    都不会读到"新索引 + 旧版本号"的组合。release 表恒为单行，防御性地取最近导入的一行
    """
    result = await session.exec(
        select(HmdbReleaseInDB.version, HmdbMetaboliteInDB.rel_path)
        .select_from(HmdbReleaseInDB)
        .outerjoin(HmdbMetaboliteInDB, col(HmdbMetaboliteInDB.accession) == accession)
        .order_by(col(HmdbReleaseInDB.imported_at).desc())  # pylint: disable=no-member
        .limit(1)
    )
    row = result.first()
    return None if row is None else (row[0], row[1])


async def resolve_metabolite_xml(session: AsyncSession, accession: str) -> HmdbXmlFile:
    """已规范化的 accession → 磁盘上的 XML 文件。

    失败口径：
    - 数据根目录未配置 / 参考库或表还不存在 / 索引为空 → 503（部署未完成，与"条目不存在"区分开）
    - 索引里没有该 accession → 404
    - 索引里有、磁盘上没有 → 404 + ERROR 日志（XML 没拷全，或版本目录与库里 version 不一致）
    - 路径不安全 / 其它 IO 错误 → 500
    """
    root = refdb_data_root()
    if root is None:
        raise hmdb_storage_not_configured_exception

    with translate_missing_refdb(hmdb_index_not_loaded_exception):
        found = await get_release_and_rel_path(session, accession)
    if found is None:
        raise hmdb_index_not_loaded_exception
    version, rel_path = found
    if rel_path is None:
        raise hmdb_metabolite_not_found_exception

    try:
        path = build_data_file_path(root, HMDB_DATASET, version, rel_path, f"{accession}.xml")
    except ValueError as exc:
        logger.error("hmdb xml path rejected accession=%s: %s", accession, exc)
        raise internal_server_error_exception from exc

    stat_result = await stat_data_file(
        path,
        missing=hmdb_xml_missing_exception,
        what="hmdb xml",
        detail=f"accession={accession} version={version}",
    )
    return HmdbXmlFile(accession=accession, version=version, path=path, stat_result=stat_result)
