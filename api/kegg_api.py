#########################
# KEGG API - KEGG 参考库接口层（对照 KEGG 官方 REST API：info / list / find / get / link）
# 职责: 路径参数声明、登录闸、把"参考库还没导入"转成 503、选择响应类型（JSON / PNG）
# 说明:
#   - 路径写法与官方一致：/kegg/<operation>/<argument>[/<argument2>]，多个条目用 + 连接
#   - 默认返回 JSON；get/<map>/image 返回 PNG，get/<br>/json 返回整棵 BRITE 树
#   - 官方的 conv / ddi 不提供（参考库里没有外部 ID 映射与药物数据）
#########################
from __future__ import annotations

from typing import Annotated

from fastapi import Path, Response
from fastapi.responses import FileResponse, JSONResponse

from api.user_api import TokenDep
from api_services import kegg_service
from database.refdb import RefdbSessionDep, translate_missing_refdb
from exceptions.kegg_exceptions import kegg_bad_request, kegg_not_loaded_exception
from models.kegg_models import (
    KeggFindResponse,
    KeggGetResponse,
    KeggInfo,
    KeggLinkResponse,
    KeggListResponse,
)
from tools.logger import get_logger

logger = get_logger("api.kegg")

# 浏览器私有缓存 1 天：同一版本内数据不变（通路图另有 ETag / Last-Modified）
KEGG_CACHE_CONTROL = "private, max-age=86400"
# 官方 get 选项中本库不提供的（返回 400）
UNSUPPORTED_GET_OPTIONS = ("aaseq", "ntseq", "mol", "kcf", "conf", "kgml", "image2x")

DatabasePath = Annotated[str, Path(description="kegg / compound / reaction / pathway / brite，或缩写 cpd / rn / path / br")]
EntriesPath = Annotated[str, Path(description="条目 ID，多个用 + 连接，如 C00031+C00022；可带官方前缀 cpd: / rn: / path: / br:")]


async def kegg_info(database: DatabasePath, current_user: TokenDep, session: RefdbSessionDep) -> KeggInfo:
    """【info/<database>】数据版本、构建时间、条目数与 KEGG 官方 release 快照"""
    logger.debug("kegg info user=%s database=%s", current_user.id, database)
    with translate_missing_refdb(kegg_not_loaded_exception):
        return await kegg_service.get_info(session, database)


async def kegg_list(
    target: Annotated[str, Path(description="库名（列出全部）或条目 ID（最多 10 个，用 + 连接）")],
    current_user: TokenDep,
    session: RefdbSessionDep,
) -> KeggListResponse:
    """【list/<database> | list/<dbentries>】条目 ID 与名称"""
    logger.debug("kegg list user=%s target=%s", current_user.id, target)
    with translate_missing_refdb(kegg_not_loaded_exception):
        return await kegg_service.list_entries(session, target)


async def kegg_find(
    database: DatabasePath,
    query: Annotated[str, Path(description="关键词（+ 连接表示同时满足，双引号内为一个整体）")],
    current_user: TokenDep,
    session: RefdbSessionDep,
) -> KeggFindResponse:
    """【find/<database>/<query>】按 ID 与名称类字段检索"""
    logger.debug("kegg find user=%s database=%s query=%s", current_user.id, database, query)
    with translate_missing_refdb(kegg_not_loaded_exception):
        return await kegg_service.find_entries(session, database, query, None)


async def kegg_find_option(
    database: DatabasePath,
    query: Annotated[str, Path(description="分子式（C6H12O6）、质量（180.06）或质量区间（180-181）")],
    option: Annotated[str, Path(description="formula / exact_mass / mol_weight / nop（仅 compound）")],
    current_user: TokenDep,
    session: RefdbSessionDep,
) -> KeggFindResponse:
    """【find/<database>/<query>/<option>】

    - formula：元素顺序无关的部分匹配（O5C7 命中同时含 C7、O5 的分子式），完全相同的排在最前
    - exact_mass / mol_weight：按查询的小数位四舍五入（180.06 → 180.055 ≤ x < 180.065），a-b 为闭区间
    - nop：关键词不做切分，整串原样匹配
    """
    logger.debug("kegg find user=%s database=%s query=%s option=%s", current_user.id, database, query, option)
    with translate_missing_refdb(kegg_not_loaded_exception):
        return await kegg_service.find_entries(session, database, query, option)


async def kegg_get(entries: EntriesPath, current_user: TokenDep, session: RefdbSessionDep) -> KeggGetResponse:
    """【get/<dbentries>】条目详情与关联（最多 10 个，可混合多个库）；一个都不存在返回 404"""
    logger.debug("kegg get user=%s entries=%s", current_user.id, entries)
    with translate_missing_refdb(kegg_not_loaded_exception):
        return await kegg_service.get_entries(session, entries)


async def kegg_get_option(
    entries: EntriesPath,
    option: Annotated[str, Path(description="image（通路图 PNG）或 json（整棵 BRITE 树）")],
    current_user: TokenDep,
    session: RefdbSessionDep,
) -> Response:
    """【get/<dbentries>/<option>】

    - image：一个通路（map 开头）的 PNG 原图，带 ETag / Last-Modified
    - json：一棵 BRITE 树（br 开头），结构同官方 JSON：{name, children: [{name, entry_id?, entry_type?, children?}]}
    - 官方的其它选项（aaseq / ntseq / mol / kcf / conf / kgml / image2x）本库不提供，返回 400
    """
    normalized = option.strip().lower()
    logger.debug("kegg get user=%s entries=%s option=%s", current_user.id, entries, normalized)
    if normalized == kegg_service.GET_IMAGE_OPTION:
        with translate_missing_refdb(kegg_not_loaded_exception):
            pathway_id, path, stat_result = await kegg_service.resolve_pathway_image(session, entries)
        return FileResponse(
            path,
            media_type="image/png",
            filename=f"{pathway_id}.png",
            stat_result=stat_result,
            content_disposition_type="inline",
            headers={"Cache-Control": KEGG_CACHE_CONTROL},
        )
    if normalized == kegg_service.GET_JSON_OPTION:
        with translate_missing_refdb(kegg_not_loaded_exception):
            tree = await kegg_service.get_brite_tree(session, entries)
        return JSONResponse(tree, headers={"Cache-Control": KEGG_CACHE_CONTROL})
    if normalized in UNSUPPORTED_GET_OPTIONS:
        raise kegg_bad_request(f"option {normalized!r} is not available in this database (available: image, json)")
    raise kegg_bad_request(f"unknown get option {option!r} (available: image, json)")


async def kegg_link(
    target_db: Annotated[str, Path(description="目标库：compound / reaction / pathway / brite")],
    source: Annotated[str, Path(description="源库名（整库）或条目 ID（用 + 连接）")],
    current_user: TokenDep,
    session: RefdbSessionDep,
) -> KeggLinkResponse:
    """【link/<target_db>/<source_db | dbentries>】

    支持 compound ↔ pathway、compound ↔ reaction、reaction ↔ pathway、compound ↔ brite
    """
    logger.debug("kegg link user=%s target=%s source=%s", current_user.id, target_db, source)
    with translate_missing_refdb(kegg_not_loaded_exception):
        return await kegg_service.link_entries(session, target_db, source)
