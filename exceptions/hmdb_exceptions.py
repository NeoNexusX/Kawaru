from fastapi import HTTPException
from starlette import status

from exceptions.utils_exception import format_exception_detail

# 未配置 refdb.data_root：部署未完成（与"条目不存在"区分开，前端可提示功能未就绪）
hmdb_storage_not_configured_exception = HTTPException(
    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
    detail=format_exception_detail("Reference data root is not configured"),
)

# 参考库 / 表还不存在或 hmdb_release 为空：索引尚未导入（部署时由 tools/refdb_sync.py 自动导入）
hmdb_index_not_loaded_exception = HTTPException(
    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
    detail=format_exception_detail("HMDB index is not loaded"),
)

# 索引中没有该 accession
hmdb_metabolite_not_found_exception = HTTPException(
    status_code=status.HTTP_404_NOT_FOUND,
    detail=format_exception_detail("HMDB metabolite not found"),
)

# 索引里有该条目、磁盘上却没有 XML（未拷全，或版本目录名与库里的 version 不一致）
hmdb_xml_missing_exception = HTTPException(
    status_code=status.HTTP_404_NOT_FOUND,
    detail=format_exception_detail("HMDB XML file missing"),
)


__all__ = [
    "hmdb_index_not_loaded_exception",
    "hmdb_metabolite_not_found_exception",
    "hmdb_storage_not_configured_exception",
    "hmdb_xml_missing_exception",
]
