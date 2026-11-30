from fastapi import HTTPException
from starlette import status

from exceptions.utils_exception import format_exception_detail

# 参考库里还没有 KEGG 数据（库 / 表不存在或 kegg_release 为空）：部署未完成，与"条目不存在"区分开
kegg_not_loaded_exception = HTTPException(
    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
    detail=format_exception_detail("KEGG database is not loaded"),
)

# 未配置 refdb.data_root：读不到磁盘上的通路图
kegg_storage_not_configured_exception = HTTPException(
    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
    detail=format_exception_detail("Reference data root is not configured"),
)

# get 请求的条目在库里一个都不存在（与官方一致返回 404）
kegg_entries_not_found_exception = HTTPException(
    status_code=status.HTTP_404_NOT_FOUND,
    detail=format_exception_detail("KEGG entries not found"),
)

# 库里有通路图记录、磁盘上却没有文件（raw/ 没拷全）
kegg_image_missing_exception = HTTPException(
    status_code=status.HTTP_404_NOT_FOUND,
    detail=format_exception_detail("KEGG pathway image missing"),
)


def kegg_bad_request(message: str) -> HTTPException:
    """语法错误、库名不认识、选项不支持、条目数超限等（与官方一致返回 400）"""
    return HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=format_exception_detail(message))


__all__ = [
    "kegg_bad_request",
    "kegg_entries_not_found_exception",
    "kegg_image_missing_exception",
    "kegg_not_loaded_exception",
    "kegg_storage_not_configured_exception",
]
