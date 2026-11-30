#########################
# HMDB API - HMDB 代谢物索引接口层
# 职责: 参数声明与校验（accession 格式）、登录闸、把解析好的 XML 文件交给 FileResponse
# 说明: 返回 XML 原文（application/xml）而不是 JSON；索引在独立参考库（RefdbSessionDep），
#       与 SI 注释库接口（annotation_api，业务库）相互独立
#########################
from __future__ import annotations

from typing import Annotated

from fastapi import Path
from fastapi.responses import FileResponse

from api.user_api import TokenDep
from api_services.hmdb_service import resolve_metabolite_xml
from database.refdb import RefdbSessionDep
from exceptions.hmdb_exceptions import hmdb_metabolite_not_found_exception
from models.hmdb_models import ACCESSION_INPUT_PATTERN, normalize_accession
from tools.logger import get_logger

logger = get_logger("api.hmdb")

# 浏览器私有缓存 1 天：同一版本内 XML 不变；换版本后文件的 ETag / Last-Modified 随之变化
HMDB_XML_CACHE_CONTROL = "private, max-age=86400"


async def get_metabolite_xml(
    accession: Annotated[
        str,
        Path(
            pattern=ACCESSION_INPUT_PATTERN,
            description="HMDB accession，如 HMDB0000001；大小写不敏感，兼容 5 位旧号 HMDB00001",
        ),
    ],
    current_user: TokenDep,
    async_session: RefdbSessionDep,
) -> FileResponse:
    """【HMDB 代谢物 XML（需登录）】按 accession 返回该代谢物的 XML 原文

    流程：
    1. 登录闸（current_user 仅作门槛）；accession 格式不符由 FastAPI 返回 422
    2. 规范化 accession（转大写、5 位旧号补零）→ 查索引拿 version + rel_path
    3. 拼 {refdb.data_root}/hmdb-{version}/{rel_path}，确认文件存在后流式返回

    注意：
    - 返回 application/xml 原文（含 <?xml?> 声明与 <hmdb> 外层），前端按 XML 解析
    - 503：根目录未配置或索引未导入；404：条目不存在或 XML 文件缺失
    - FileResponse 自动带 ETag / Last-Modified / Accept-Ranges；另加浏览器私有缓存 1 天
    """
    normalized = normalize_accession(accession)
    if normalized is None:  # 路径参数 pattern 已校验过，这里只是兜底
        raise hmdb_metabolite_not_found_exception

    xml_file = await resolve_metabolite_xml(async_session, normalized)
    logger.debug(
        "hmdb xml served user=%s accession=%s version=%s size=%s",
        current_user.id,
        normalized,
        xml_file.version,
        xml_file.stat_result.st_size,
    )
    return FileResponse(
        xml_file.path,
        media_type="application/xml",
        filename=f"{normalized}.xml",
        stat_result=xml_file.stat_result,
        content_disposition_type="inline",
        headers={"Cache-Control": HMDB_XML_CACHE_CONTROL},
    )
