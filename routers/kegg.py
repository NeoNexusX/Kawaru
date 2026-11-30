from typing import Annotated

from fastapi import APIRouter, Depends, Response

from api.kegg_api import (
    kegg_find,
    kegg_find_option,
    kegg_get,
    kegg_get_option,
    kegg_info,
    kegg_link,
    kegg_list,
)
from models.kegg_models import (
    KeggFindResponse,
    KeggGetResponse,
    KeggInfo,
    KeggLinkResponse,
    KeggListResponse,
)

# KEGG 参考库（对照 KEGG 官方 REST API：/kegg/<operation>/<argument>...），全部需要登录
kegg_router = APIRouter(prefix="/kegg", tags=["kegg"])

KeggInfoDep = Annotated[KeggInfo, Depends(kegg_info)]
KeggListDep = Annotated[KeggListResponse, Depends(kegg_list)]
KeggFindDep = Annotated[KeggFindResponse, Depends(kegg_find)]
KeggFindOptionDep = Annotated[KeggFindResponse, Depends(kegg_find_option)]
KeggGetDep = Annotated[KeggGetResponse, Depends(kegg_get)]
KeggLinkDep = Annotated[KeggLinkResponse, Depends(kegg_link)]


@kegg_router.get("/info/{database}", response_model=KeggInfo)
async def kegg_info_route(result: KeggInfoDep):
    """info/<database>：版本与条目数（kegg 为整体）"""
    return result


@kegg_router.get("/list/{target}", response_model=KeggListResponse)
async def kegg_list_route(result: KeggListDep):
    """list/<database> 或 list/<dbentries>：ID 与名称"""
    return result


@kegg_router.get("/find/{database}/{query}", response_model=KeggFindResponse, response_model_exclude_none=True)
async def kegg_find_route(result: KeggFindDep):
    """find/<database>/<query>：关键词检索"""
    return result


@kegg_router.get(
    "/find/{database}/{query}/{option}", response_model=KeggFindResponse, response_model_exclude_none=True
)
async def kegg_find_option_route(result: KeggFindOptionDep):
    """find/compound/<query>/<formula | exact_mass | mol_weight | nop>"""
    return result


@kegg_router.get("/get/{entries}", response_model=KeggGetResponse)
async def kegg_get_route(result: KeggGetDep):
    """get/<dbentries>：条目详情与关联"""
    return result


# get/<dbentries>/<option> 返回 PNG 或整棵树的 JSON（Response 子类）：FastAPI 不允许对 Response 子类做
# Depends 注入，因此与流式下载端点一样，用 add_api_route 直接注册带完整签名的处理函数
kegg_router.add_api_route(
    "/get/{entries}/{option}",
    kegg_get_option,
    methods=["GET"],
    response_class=Response,
    summary="get/<dbentries>/<option>：通路图 PNG（image）或 BRITE 树（json）",
    responses={
        200: {"content": {"image/png": {}, "application/json": {}}, "description": "通路图或 BRITE 树"},
        400: {"description": "选项不支持或条目不符合要求"},
        404: {"description": "条目不存在或通路图缺失"},
    },
)


@kegg_router.get("/link/{target_db}/{source}", response_model=KeggLinkResponse)
async def kegg_link_route(result: KeggLinkDep):
    """link/<target_db>/<source>：交叉关联"""
    return result
