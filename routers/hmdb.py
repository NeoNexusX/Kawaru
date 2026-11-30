from fastapi import APIRouter, Depends, Response

from api.hmdb_api import get_metabolite_xml
from database.visit_stats import count_visit

hmdb_router = APIRouter(prefix="/hmdb", tags=["hmdb"])  # HMDB 代谢物索引（与 /annotations 下的 SI 注释库相互独立）

########################
# HMDB 代谢物 XML API
#########################

# 返回 XML 文件本体（FileResponse）而不是 JSON：FastAPI 不允许对 Response 子类做 Depends 注入，
# 因此与流式下载端点一样，用 add_api_route 直接注册带完整签名的处理函数。
# response_class=Response 只影响文档：不让 OpenAPI 把 200 误标成 application/json
hmdb_router.add_api_route(
    "/metabolites/{accession}/xml",
    get_metabolite_xml,
    methods=["GET"],
    response_class=Response,
    dependencies=[Depends(count_visit)],
    summary="HMDB 代谢物 XML（需登录）",
    responses={
        200: {"description": "XML 原文", "content": {"application/xml": {"schema": {"type": "string"}}}},
        404: {"description": "条目不存在或 XML 文件缺失"},
        503: {"description": "HMDB 根目录未配置或索引未导入"},
    },
)
