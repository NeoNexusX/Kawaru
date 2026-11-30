#########################
# KEGG Service - KEGG 参考库查询（对照 KEGG 官方 REST API 语义）
# 职责: 库名 / 条目 ID / 关键词 / 分子式 / 质量查询的解析，以及 info、list、find、get、link 的查询组装
# 说明:
#   - 只读查询独立参考库（RefdbSessionDep），数据由 tools/refdb_sync.py 导入
#   - 语义对齐 https://www.kegg.jp/kegg/rest/keggapi.html：
#       get 与 list/<dbentries> 一次最多 10 条，image / json 选项只能 1 条；
#       find 关键词用 + 连接表示同时满足（双引号内为一个整体），匹配 ID 与名称类字段；
#       formula 为元素顺序无关的部分匹配（按组分比对，口径已用官方接口实测核对）；
#       exact_mass / mol_weight 按查询的小数位四舍五入，a-b 为闭区间
#   - 解析函数只抛 ValueError（便于单测），在这里统一转成 400；查询全部用方言无关的写法
#########################
from __future__ import annotations

import os
import re
from collections import defaultdict
from collections.abc import Iterable
from decimal import Decimal
from pathlib import Path
from typing import Any

from sqlalchemy import func, or_
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from api_services.refdb_file_service import build_data_file_path, stat_data_file
from database.refdb import refdb_data_root
from exceptions.common_exceptions import internal_server_error_exception
from exceptions.kegg_exceptions import (
    kegg_bad_request,
    kegg_entries_not_found_exception,
    kegg_image_missing_exception,
    kegg_not_loaded_exception,
    kegg_storage_not_configured_exception,
)
from models.kegg_models import (
    KeggBriteEntry,
    KeggBriteInDB,
    KeggBriteNodeInDB,
    KeggBritePath,
    KeggCompoundBriteInDB,
    KeggCompoundEntry,
    KeggCompoundInDB,
    KeggCompoundPathwayInDB,
    KeggCompoundReactionInDB,
    KeggFindItem,
    KeggFindResponse,
    KeggGetResponse,
    KeggInfo,
    KeggLink,
    KeggLinkResponse,
    KeggListItem,
    KeggListResponse,
    KeggPathwayEntry,
    KeggPathwayImage,
    KeggPathwayImageInDB,
    KeggPathwayInDB,
    KeggReactionEntry,
    KeggReactionInDB,
    KeggReactionPathwayInDB,
    KeggRef,
    KeggReleaseInDB,
)
from tools.logger import get_logger

logger = get_logger("api_services.kegg")

KEGG_DATASET = "kegg"  # 版本目录前缀：{refdb.data_root}/kegg-<版本>/

# 库名与官方缩写
DATABASES = {
    "compound": "compound",
    "cpd": "compound",
    "reaction": "reaction",
    "rn": "reaction",
    "pathway": "pathway",
    "path": "pathway",
    "brite": "brite",
    "br": "brite",
}
KEGG_ALL = "kegg"
MAX_ENTRIES = 10  # 官方：get 与 list/<dbentries> 一次最多 10 条
MAX_LINK_ENTRIES = 1000  # 官方未规定；防止超长 IN 列表
MASS_OPTIONS = ("exact_mass", "mol_weight")
FIND_OPTIONS = ("formula", *MASS_OPTIONS, "nop")
# 官方 get 选项里本库提供的只有这两个；其余（aaseq / ntseq / mol / kcf / conf / kgml / image2x）返回 400
GET_IMAGE_OPTION = "image"
GET_JSON_OPTION = "json"
MAX_BRITE_DEPTH = 64  # 回溯 BRITE 父节点的上限（实际最深 24 层），防御环
IMAGE_ROOT = "raw"  # 通路图在版本目录的 raw/ 下

# 条目 ID 规则：(库名, 正则, 规范前缀)；大小写不敏感，输出统一成官方写法
_ENTRY_RULES = (
    ("compound", re.compile(r"[Cc]([0-9]{5})"), "C"),
    ("reaction", re.compile(r"[Rr]([0-9]{5})"), "R"),
    ("pathway", re.compile(r"[Mm][Aa][Pp]([0-9]{5})"), "map"),
    ("brite", re.compile(r"[Bb][Rr]([0-9]{5})"), "br"),
)
_ELEMENT = re.compile(r"([A-Z][a-z]?)([0-9]*)")
# 分子式的组分边界："." 分隔盐 / 水合物的各部分，括号里是聚合物的重复单元等
_FORMULA_COMPONENT_SEPARATORS = re.compile(r"[.()]")
_MASS_QUERY = re.compile(r"([0-9]+(?:\.[0-9]+)?)(?:-([0-9]+(?:\.[0-9]+)?))?")


#########################
# 解析（纯函数，只抛 ValueError）
#########################
def database_of(name: str) -> str | None:
    """库名或官方缩写 → 规范库名；不认识返回 None"""
    return DATABASES.get(name.strip().lower())


def parse_entry(raw: str) -> tuple[str, str]:
    """单个条目 → (库名, 规范 ID)；允许官方前缀（cpd:C00031、path:map00010、rn:R00001、br:br08001）"""
    value = raw.strip()
    prefix_database = None
    if ":" in value:
        prefix, value = value.split(":", 1)
        prefix_database = database_of(prefix)
        if prefix_database is None:
            raise ValueError(f"unsupported entry prefix: {prefix!r}")
        value = value.strip()
    for database, pattern, canonical_prefix in _ENTRY_RULES:
        match = pattern.fullmatch(value)
        if match is None:
            continue
        if prefix_database is not None and prefix_database != database:
            raise ValueError(f"entry prefix does not match its ID: {raw!r}")
        return database, f"{canonical_prefix}{match.group(1)}"
    raise ValueError(f"unrecognized entry ID {raw!r} (supported: C00001, R00001, map00010, br08001)")


def parse_entries(raw: str, limit: int) -> list[tuple[str, str]]:
    """+ 连接的多个条目 → [(库名, 规范 ID)]（保序去重）；为空或超过 limit 抛 ValueError"""
    items = [item for item in raw.split("+") if item.strip()]
    if not items:
        raise ValueError("no entry given")
    if len(items) > limit:
        raise ValueError(f"too many entries: at most {limit} per request")
    return list(dict.fromkeys(parse_entry(item) for item in items))


def parse_keywords(query: str) -> list[str]:
    """+ 分隔多个关键词（同时满足）；双引号内视为一个整体（其中的 + 与空格保留）"""
    terms: list[str] = []
    buffer: list[str] = []
    quoted = False
    for char in query:
        if char == '"':
            quoted = not quoted
        elif char == "+" and not quoted:
            terms.append("".join(buffer))
            buffer = []
        else:
            buffer.append(char)
    terms.append("".join(buffer))
    return [term.strip() for term in terms if term.strip()]


def parse_formula_query(query: str) -> dict[str, int]:
    """查询分子式 → 元素计数；只允许"元素符号 + 个数"的串（如 C6H12O6、O5C7）"""
    counts: dict[str, int] = {}
    position = 0
    text = query.strip()
    for match in _ELEMENT.finditer(text):
        if match.start() != position:
            break
        number = int(match.group(2) or 1)
        if number == 0:
            raise ValueError(f"invalid formula {query!r}: element count must be positive")
        counts[match.group(1)] = counts.get(match.group(1), 0) + number
        position = match.end()
    if position != len(text) or not counts:
        raise ValueError(f"invalid formula {query!r} (expected element symbols with counts, e.g. C6H12O6)")
    return counts


def formula_components(formula: str) -> list[frozenset[tuple[str, int]]]:
    """化合物分子式 → 各组分的 (元素, 个数) 集合

    按 "." 与括号拆成组分（C2H4NO2R(C2H2NOR)n → C2H4NO2R、C2H2NOR；MgSO4. 7H2O → MgSO4、H2O），
    组分内逐个记录"元素 + 个数"，不跨组分累加；倍数、n、空格、电荷等非元素字符忽略
    """
    components: list[frozenset[tuple[str, int]]] = []
    for part in _FORMULA_COMPONENT_SEPARATORS.split(formula):
        tokens = frozenset((element, int(number or 1)) for element, number in _ELEMENT.findall(part))
        if tokens:
            components.append(tokens)
    return components


def formula_matches(components: list[frozenset[tuple[str, int]]], query: dict[str, int]) -> bool:
    """官方语义的"部分匹配"：某一个组分里，查询的每个元素都出现且个数相同（其它元素不限，顺序无关）

    与官方 find/compound/<formula>/formula 实测一致：C2H2NOR 命中 C2H4NO2R(C2H2NOR)n；
    C6H12O6 不命中 H2O(C6H10O5)n（元素分散在不同组分，累加凑出来的不算）
    """
    wanted = frozenset(query.items())
    return any(wanted <= component for component in components)


def formula_is_exact(components: list[frozenset[tuple[str, int]]], query: dict[str, int]) -> bool:
    """分子式与查询完全相同：只有一个组分，且元素与个数一一对应"""
    return components == [frozenset(query.items())]


def parse_mass_query(query: str) -> tuple[float, float, bool]:
    """质量查询 → (下限, 上限, 上限是否包含)。

    单值按查询的小数位四舍五入：174.05 → 174.045 ≤ x < 174.055；a-b 为闭区间：300 ≤ x ≤ 310
    """
    match = _MASS_QUERY.fullmatch(query.strip())
    if match is None:
        raise ValueError(f"invalid mass {query!r} (expected 174.05 or 300-310)")
    low_text, high_text = match.groups()
    if high_text is not None:
        low, high = Decimal(low_text), Decimal(high_text)
        if low > high:
            raise ValueError(f"invalid mass range {query!r}: lower bound exceeds upper bound")
        return float(low), float(high), True
    value = Decimal(low_text)
    exponent = value.as_tuple().exponent
    assert isinstance(exponent, int)  # 正则保证了是有限小数
    half = Decimal(5).scaleb(exponent - 1)
    return float(value - half), float(value + half), False


def split_names(value: str) -> list[str]:
    """'; ' 连接的名称串 → 列表"""
    return [name.strip() for name in value.split(";") if name.strip()]


def first_name(value: str) -> str:
    names = split_names(value)
    return names[0] if names else ""


def _resolve_database(name: str) -> str:
    database = database_of(name)
    if database is None:
        raise kegg_bad_request(
            f"unsupported database {name!r} (supported: compound, reaction, pathway, brite; aliases cpd, rn, path, br)"
        )
    return database


def _parse_entries_or_400(raw: str, limit: int) -> list[tuple[str, str]]:
    try:
        return parse_entries(raw, limit)
    except ValueError as exc:
        # list / link 的同一位置既可以是库名也可以是条目：纯字母的多半是写错或不支持的库名
        if raw.strip().isalpha():
            raise kegg_bad_request(
                f"unsupported database {raw!r} (supported: compound, reaction, pathway, brite; aliases cpd, rn, path, br)"
            ) from exc
        raise kegg_bad_request(str(exc)) from exc


def _group_ids(parsed: Iterable[tuple[str, str]]) -> dict[str, list[str]]:
    grouped: dict[str, list[str]] = defaultdict(list)
    for database, entry_id in parsed:
        grouped[database].append(entry_id)
    return grouped


#########################
# info
#########################
async def _current_release(session: AsyncSession) -> KeggReleaseInDB:
    release = (
        await session.exec(
            select(KeggReleaseInDB).order_by(col(KeggReleaseInDB.imported_at).desc()).limit(1)  # pylint: disable=no-member
        )
    ).first()
    if release is None:
        raise kegg_not_loaded_exception
    return release


def _upstream_line(release_text: str, database: str) -> str:
    """从 KEGG info/kegg 快照里取该库那一行（如 'compound    19,692  2026/11/16'）"""
    for line in release_text.splitlines():
        words = line.split()
        if words and words[0] == database:
            return line.strip()
    return ""


async def get_info(session: AsyncSession, database: str) -> KeggInfo:
    """info/<database>：kegg 返回整体信息，具体库返回该库的条目数与官方 release 那一行"""
    target = KEGG_ALL if database.strip().lower() == KEGG_ALL else _resolve_database(database)
    release = await _current_release(session)
    counts = {key: int(value) for key, value in (release.counts or {}).items()}
    if target == KEGG_ALL:
        entries, upstream = counts, release.upstream_release
    else:
        entries, upstream = {target: counts.get(target, 0)}, _upstream_line(release.upstream_release, target)
    return KeggInfo(
        database=target,
        version=release.version,
        built_at=release.built_at,
        imported_at=release.imported_at,
        entries=entries,
        upstream_release=upstream,
    )


#########################
# list
#########################
async def _names(session: AsyncSession, database: str, ids: list[str] | None) -> dict[str, str]:
    """库内条目 → 显示名称（ids 为 None 表示全部）；按 ID 排序"""
    if database == "compound":
        stmt = select(KeggCompoundInDB.id, KeggCompoundInDB.name).order_by(KeggCompoundInDB.id)
        id_column = col(KeggCompoundInDB.id)
    elif database == "reaction":
        stmt = select(KeggReactionInDB.id, KeggReactionInDB.name).order_by(KeggReactionInDB.id)
        id_column = col(KeggReactionInDB.id)
    elif database == "pathway":
        stmt = select(KeggPathwayInDB.id, KeggPathwayInDB.name).order_by(KeggPathwayInDB.id)
        id_column = col(KeggPathwayInDB.id)
    else:
        stmt = select(KeggBriteInDB.id, KeggBriteInDB.name, KeggBriteInDB.title).order_by(KeggBriteInDB.id)
        id_column = col(KeggBriteInDB.id)
    if ids is not None:
        stmt = stmt.where(id_column.in_(ids))
    rows = (await session.exec(stmt)).all()
    if database == "brite":
        return {row[0]: row[1] or row[2] for row in rows}
    if database == "reaction":
        return {row[0]: first_name(row[1]) for row in rows}
    return {row[0]: row[1] for row in rows}


async def list_entries(session: AsyncSession, target: str) -> KeggListResponse:
    """list/<database>：全部 ID 与名称；list/<dbentries>：指定条目（最多 10 个）"""
    database = database_of(target)
    if database is not None:
        names = await _names(session, database, None)
        return KeggListResponse(entries=[KeggListItem(id=key, name=value) for key, value in names.items()], missing=[])

    parsed = _parse_entries_or_400(target, MAX_ENTRIES)
    found: dict[tuple[str, str], str] = {}
    for db, ids in _group_ids(parsed).items():
        for entry_id, name in (await _names(session, db, ids)).items():
            found[(db, entry_id)] = name
    return KeggListResponse(
        entries=[KeggListItem(id=entry_id, name=found[(db, entry_id)]) for db, entry_id in parsed if (db, entry_id) in found],
        missing=[entry_id for db, entry_id in parsed if (db, entry_id) not in found],
    )


#########################
# find
#########################
def _compound_find_item(row: Any) -> KeggFindItem:
    return KeggFindItem(id=row[0], name=row[1], formula=row[2], exact_mass=row[3], mol_weight=row[4])


_COMPOUND_FIND_COLUMNS = (
    KeggCompoundInDB.id,
    KeggCompoundInDB.name,
    KeggCompoundInDB.formula,
    KeggCompoundInDB.exact_mass,
    KeggCompoundInDB.mol_weight,
)


async def _find_keywords(session: AsyncSession, database: str, terms: list[str]) -> list[KeggFindItem]:
    """每个关键词在 ID 或名称类字段里出现（不区分大小写，LIKE 通配符已转义），多个关键词同时满足"""

    def matches_all(fields: list[Any]) -> list[Any]:
        return [or_(*[col(field).contains(term, autoescape=True) for field in fields]) for term in terms]

    if database == "compound":
        stmt = (
            select(*_COMPOUND_FIND_COLUMNS)
            .where(*matches_all([KeggCompoundInDB.id, KeggCompoundInDB.synonyms]))
            .order_by(KeggCompoundInDB.id)
        )
        return [_compound_find_item(row) for row in (await session.exec(stmt)).all()]
    if database == "reaction":
        stmt = (
            select(KeggReactionInDB.id, KeggReactionInDB.name)
            .where(*matches_all([KeggReactionInDB.id, KeggReactionInDB.name, KeggReactionInDB.definition]))
            .order_by(KeggReactionInDB.id)
        )
        return [KeggFindItem(id=row[0], name=first_name(row[1])) for row in (await session.exec(stmt)).all()]
    if database == "pathway":
        stmt = (
            select(KeggPathwayInDB.id, KeggPathwayInDB.name)
            .where(*matches_all([KeggPathwayInDB.id, KeggPathwayInDB.name]))
            .order_by(KeggPathwayInDB.id)
        )
        return [KeggFindItem(id=row[0], name=row[1]) for row in (await session.exec(stmt)).all()]
    stmt = (
        select(KeggBriteInDB.id, KeggBriteInDB.name, KeggBriteInDB.title)
        .where(*matches_all([KeggBriteInDB.id, KeggBriteInDB.name, KeggBriteInDB.title]))
        .order_by(KeggBriteInDB.id)
    )
    return [KeggFindItem(id=row[0], name=row[1] or row[2]) for row in (await session.exec(stmt)).all()]


async def _find_formula(session: AsyncSession, query: dict[str, int]) -> list[KeggFindItem]:
    """分子式部分匹配：SQL 按"元素+个数"片段粗筛，再按组分逐条精确比对；完全相同的排在最前

    粗筛是必要条件（宁多勿漏）：命中的组分里每个 (元素, 个数) 都以 C6 / N 这样的片段原样出现在分子式串里；
    LIKE 不区分大小写、C6 也会匹配 C60，多出来的由精确比对剔除
    """
    stmt = select(*_COMPOUND_FIND_COLUMNS).where(col(KeggCompoundInDB.formula) != "")
    for element, number in query.items():
        token = element if number == 1 else f"{element}{number}"
        stmt = stmt.where(col(KeggCompoundInDB.formula).contains(token, autoescape=True))
    matched: list[tuple[bool, str, Any]] = []
    for row in (await session.exec(stmt)).all():
        components = formula_components(row[2])
        if formula_matches(components, query):
            matched.append((not formula_is_exact(components, query), row[0], row))
    matched.sort(key=lambda item: (item[0], item[1]))
    return [_compound_find_item(row) for _, _, row in matched]


async def _find_mass(session: AsyncSession, option: str, bounds: tuple[float, float, bool]) -> list[KeggFindItem]:
    low, high, inclusive = bounds
    column = col(KeggCompoundInDB.exact_mass) if option == "exact_mass" else col(KeggCompoundInDB.mol_weight)
    upper = column <= high if inclusive else column < high
    stmt = select(*_COMPOUND_FIND_COLUMNS).where(column >= low, upper).order_by(KeggCompoundInDB.id)
    return [_compound_find_item(row) for row in (await session.exec(stmt)).all()]


async def find_entries(session: AsyncSession, database: str, query: str, option: str | None) -> KeggFindResponse:
    """find/<database>/<query>[/<option>]；option（formula / exact_mass / mol_weight / nop）只适用于 compound"""
    target = _resolve_database(database)
    normalized = option.strip().lower() if option is not None else None
    if normalized is not None:
        if normalized not in FIND_OPTIONS:
            raise kegg_bad_request(f"unsupported find option {option!r} (supported: {', '.join(FIND_OPTIONS)})")
        if target != "compound":
            raise kegg_bad_request(f"find option {normalized!r} applies to compound only")

    # 只在解析阶段把 ValueError 转 400：查询阶段的 pydantic ValidationError 也是 ValueError 子类，不能误报成 400
    try:
        if normalized == "formula":
            formula = parse_formula_query(query)
        elif normalized in MASS_OPTIONS:
            bounds = parse_mass_query(query)
        else:
            # nop：不做关键词切分，整串原样匹配
            terms = [query.strip()] if normalized == "nop" else parse_keywords(query)
            if not terms or not terms[0]:
                raise ValueError("empty query")
    except ValueError as exc:
        raise kegg_bad_request(str(exc)) from exc

    if normalized == "formula":
        items = await _find_formula(session, formula)
    elif normalized in MASS_OPTIONS:
        items = await _find_mass(session, normalized, bounds)
    else:
        items = await _find_keywords(session, target, terms)
    return KeggFindResponse(entries=items)


#########################
# get
#########################
async def _refs(session: AsyncSession, left: Any, right: Any, target: Any, ids: list[str]) -> dict[str, list[KeggRef]]:
    """关联表 left IN ids → 目标表（id、name），按 left 分组、目标 ID 排序"""
    stmt = (
        select(left, target.id, target.name)
        .join(target, col(target.id) == col(right))
        .where(col(left).in_(ids))
        .order_by(left, target.id)
    )
    grouped: dict[str, list[KeggRef]] = defaultdict(list)
    for key, ref_id, ref_name in (await session.exec(stmt)).all():
        grouped[key].append(KeggRef(id=ref_id, name=ref_name))
    return grouped


async def _pairs(session: AsyncSession, left: Any, right: Any, ids: list[str]) -> dict[str, list[str]]:
    """关联表 left IN ids → right 的 ID 列表，按 left 分组、排序"""
    stmt = select(left, right).where(col(left).in_(ids)).order_by(left, right)
    grouped: dict[str, list[str]] = defaultdict(list)
    for key, value in (await session.exec(stmt)).all():
        grouped[key].append(value)
    return grouped


async def _compound_brite_paths(session: AsyncSession, ids: list[str]) -> dict[str, list[KeggBritePath]]:
    """化合物所在的 BRITE 叶子 → 逐层回溯父节点 → 从根到叶子的名称路径"""
    node = KeggBriteNodeInDB
    leaves = (
        await session.exec(
            select(KeggCompoundBriteInDB.compound_id, node.id, node.brite_id)
            .join(node, col(node.id) == col(KeggCompoundBriteInDB.node_id))
            .where(col(KeggCompoundBriteInDB.compound_id).in_(ids))
            .order_by(KeggCompoundBriteInDB.compound_id, node.brite_id, node.id)
        )
    ).all()
    if not leaves:
        return {}

    nodes: dict[int, tuple[int | None, str]] = {}
    pending = {leaf_id for _, leaf_id, _ in leaves}
    for _ in range(MAX_BRITE_DEPTH):
        if not pending:
            break
        parents: set[int] = set()
        rows = (await session.exec(select(node.id, node.parent_id, node.name).where(col(node.id).in_(pending)))).all()
        for node_id, parent_id, name in rows:
            nodes[node_id] = (parent_id, name)
            if parent_id is not None:
                parents.add(parent_id)
        pending = parents - nodes.keys()

    brite_ids = sorted({brite_id for _, _, brite_id in leaves})
    brite_names = {
        brite_id: name or title
        for brite_id, name, title in (
            await session.exec(
                select(KeggBriteInDB.id, KeggBriteInDB.name, KeggBriteInDB.title).where(col(KeggBriteInDB.id).in_(brite_ids))
            )
        ).all()
    }

    result: dict[str, list[KeggBritePath]] = defaultdict(list)
    for compound_id, leaf_id, brite_id in leaves:
        path: list[str] = []
        current: int | None = leaf_id
        for _ in range(MAX_BRITE_DEPTH):
            if current is None or current not in nodes:
                break
            current, name = nodes[current][0], nodes[current][1]
            path.append(name)
        path.reverse()
        result[compound_id].append(KeggBritePath(id=brite_id, name=brite_names.get(brite_id, ""), path=path))
    return result


async def _compound_entries(session: AsyncSession, ids: list[str]) -> list[KeggCompoundEntry]:
    rows = (await session.exec(select(KeggCompoundInDB).where(col(KeggCompoundInDB.id).in_(ids)))).all()
    if not rows:
        return []
    found = [row.id for row in rows]
    pathways = await _refs(session, KeggCompoundPathwayInDB.compound_id, KeggCompoundPathwayInDB.pathway_id, KeggPathwayInDB, found)
    reactions = await _pairs(session, KeggCompoundReactionInDB.compound_id, KeggCompoundReactionInDB.reaction_id, found)
    brite = await _compound_brite_paths(session, found)
    return [
        KeggCompoundEntry(
            id=row.id,
            name=row.name,
            names=split_names(row.synonyms),
            formula=row.formula,
            exact_mass=row.exact_mass,
            mol_weight=row.mol_weight,
            comment=row.comment,
            pathways=pathways.get(row.id, []),
            reactions=reactions.get(row.id, []),
            brite=brite.get(row.id, []),
        )
        for row in rows
    ]


async def _reaction_entries(session: AsyncSession, ids: list[str]) -> list[KeggReactionEntry]:
    rows = (await session.exec(select(KeggReactionInDB).where(col(KeggReactionInDB.id).in_(ids)))).all()
    if not rows:
        return []
    found = [row.id for row in rows]
    compounds = await _refs(session, KeggCompoundReactionInDB.reaction_id, KeggCompoundReactionInDB.compound_id, KeggCompoundInDB, found)
    pathways = await _refs(session, KeggReactionPathwayInDB.reaction_id, KeggReactionPathwayInDB.pathway_id, KeggPathwayInDB, found)
    return [
        KeggReactionEntry(
            id=row.id,
            name=first_name(row.name),
            names=split_names(row.name),
            definition=row.definition,
            equation=row.equation,
            remark=row.remark,
            comment=row.comment,
            compounds=compounds.get(row.id, []),
            pathways=pathways.get(row.id, []),
        )
        for row in rows
    ]


async def _pathway_entries(session: AsyncSession, ids: list[str]) -> list[KeggPathwayEntry]:
    rows = (await session.exec(select(KeggPathwayInDB).where(col(KeggPathwayInDB.id).in_(ids)))).all()
    if not rows:
        return []
    found = [row.id for row in rows]
    images = {
        image.pathway_id: image
        for image in (
            await session.exec(select(KeggPathwayImageInDB).where(col(KeggPathwayImageInDB.pathway_id).in_(found)))
        ).all()
    }
    compounds = await _refs(session, KeggCompoundPathwayInDB.pathway_id, KeggCompoundPathwayInDB.compound_id, KeggCompoundInDB, found)
    reactions = await _pairs(session, KeggReactionPathwayInDB.pathway_id, KeggReactionPathwayInDB.reaction_id, found)

    def image_of(pathway_id: str) -> KeggPathwayImage | None:
        image = images.get(pathway_id)
        if image is None:
            return None
        return KeggPathwayImage(
            url=f"/kegg/get/{pathway_id}/{GET_IMAGE_OPTION}", width=image.width, height=image.height, bytes=image.bytes
        )

    return [
        KeggPathwayEntry(
            id=row.id,
            name=row.name,
            pathway_class=row.pathway_class,
            description=row.description,
            image=image_of(row.id),
            compounds=compounds.get(row.id, []),
            reactions=reactions.get(row.id, []),
        )
        for row in rows
    ]


async def _brite_entries(session: AsyncSession, ids: list[str]) -> list[KeggBriteEntry]:
    rows = (await session.exec(select(KeggBriteInDB).where(col(KeggBriteInDB.id).in_(ids)))).all()
    if not rows:
        return []
    node_counts = {
        brite_id: int(count)
        for brite_id, count in (
            await session.exec(
                select(KeggBriteNodeInDB.brite_id, func.count())  # pylint: disable=not-callable
                .where(col(KeggBriteNodeInDB.brite_id).in_([row.id for row in rows]))
                .group_by(KeggBriteNodeInDB.brite_id)
            )
        ).all()
    }
    return [
        KeggBriteEntry(id=row.id, name=row.name, title=row.title, category=row.category, node_count=node_counts.get(row.id, 0))
        for row in rows
    ]


_ENTRY_BUILDERS = {
    "compound": _compound_entries,
    "reaction": _reaction_entries,
    "pathway": _pathway_entries,
    "brite": _brite_entries,
}


async def get_entries(session: AsyncSession, raw: str) -> KeggGetResponse:
    """get/<dbentries>（最多 10 条，可混合多个库）：按请求顺序返回，库里不存在的列在 missing；一个都没有则 404"""
    parsed = _parse_entries_or_400(raw, MAX_ENTRIES)
    found: dict[tuple[str, str], Any] = {}
    for database, ids in _group_ids(parsed).items():
        for entry in await _ENTRY_BUILDERS[database](session, ids):
            found[(database, entry.id)] = entry
    entries = [found[key] for key in parsed if key in found]
    if not entries:
        raise kegg_entries_not_found_exception
    return KeggGetResponse(entries=entries, missing=[entry_id for database, entry_id in parsed if (database, entry_id) not in found])


def _single_entry(raw: str, database: str, option: str) -> str:
    """image / json 选项：只能 1 个条目，且必须属于指定的库"""
    parsed = _parse_entries_or_400(raw, 1)
    entry_database, entry_id = parsed[0]
    if entry_database != database:
        raise kegg_bad_request(f"option {option!r} applies to {database} entries only")
    return entry_id


async def resolve_pathway_image(session: AsyncSession, raw: str) -> tuple[str, Path, os.stat_result]:
    """get/<map>/image：返回 (通路 ID, 磁盘路径, stat)，文件交给 FileResponse 流式发送

    失败口径同 HMDB：根目录未配置 / 未导入 → 503；没有该通路图 → 404；记录在、文件不在 → 404 + ERROR 日志；
    路径不安全 / 其它 IO 错误 → 500
    """
    pathway_id = _single_entry(raw, "pathway", GET_IMAGE_OPTION)
    root = refdb_data_root()
    if root is None:
        raise kegg_storage_not_configured_exception

    # 版本号与图片记录一条语句取出（release LEFT JOIN 主键点查）：一次往返，原子切换前后不会读到"新记录 + 旧版本号"
    row = (
        await session.exec(
            select(KeggReleaseInDB.version, KeggPathwayImageInDB.rel_path)
            .select_from(KeggReleaseInDB)
            .outerjoin(KeggPathwayImageInDB, col(KeggPathwayImageInDB.pathway_id) == pathway_id)
            .order_by(col(KeggReleaseInDB.imported_at).desc())  # pylint: disable=no-member
            .limit(1)
        )
    ).first()
    if row is None:
        raise kegg_not_loaded_exception
    version, rel_path = row[0], row[1]
    if rel_path is None:
        raise kegg_entries_not_found_exception

    try:
        path = build_data_file_path(root, KEGG_DATASET, version, f"{IMAGE_ROOT}/{rel_path}", f"{pathway_id}.png")
    except ValueError as exc:
        logger.error("kegg image path rejected pathway=%s: %s", pathway_id, exc)
        raise internal_server_error_exception from exc

    stat_result = await stat_data_file(
        path, missing=kegg_image_missing_exception, what="kegg image", detail=f"pathway={pathway_id}"
    )
    return pathway_id, path, stat_result


async def get_brite_tree(session: AsyncSession, raw: str) -> dict[str, Any]:
    """get/<br>/json：整棵 BRITE 树，结构同官方 JSON（name / children），叶子带 entry_id / entry_type"""
    brite_id = _single_entry(raw, "brite", GET_JSON_OPTION)
    brite = (await session.exec(select(KeggBriteInDB).where(col(KeggBriteInDB.id) == brite_id))).first()
    if brite is None:
        raise kegg_entries_not_found_exception

    node = KeggBriteNodeInDB
    rows = (
        await session.exec(
            select(node.id, node.parent_id, node.name, node.entry_id, node.entry_type)
            .where(col(node.brite_id) == brite_id)
            .order_by(node.ord, node.id)
        )
    ).all()
    children: dict[int | None, list[Any]] = defaultdict(list)
    for row in rows:
        children[row[1]].append(row)

    def build(parent_id: int | None, depth: int) -> list[dict[str, Any]]:
        if depth > MAX_BRITE_DEPTH:
            return []
        nodes: list[dict[str, Any]] = []
        for node_id, _, name, entry_id, entry_type in children.get(parent_id, []):
            item: dict[str, Any] = {"name": name}
            if entry_id:
                item["entry_id"] = entry_id
                item["entry_type"] = entry_type
            sub = build(node_id, depth + 1)
            if sub:
                item["children"] = sub
            nodes.append(item)
        return nodes

    return {"name": brite.id, "title": brite.title or brite.name, "children": build(None, 0)}


#########################
# link
#########################
_LINK_COLUMNS = {
    ("compound", "pathway"): (KeggCompoundPathwayInDB.compound_id, KeggCompoundPathwayInDB.pathway_id),
    ("pathway", "compound"): (KeggCompoundPathwayInDB.pathway_id, KeggCompoundPathwayInDB.compound_id),
    ("compound", "reaction"): (KeggCompoundReactionInDB.compound_id, KeggCompoundReactionInDB.reaction_id),
    ("reaction", "compound"): (KeggCompoundReactionInDB.reaction_id, KeggCompoundReactionInDB.compound_id),
    ("reaction", "pathway"): (KeggReactionPathwayInDB.reaction_id, KeggReactionPathwayInDB.pathway_id),
    ("pathway", "reaction"): (KeggReactionPathwayInDB.pathway_id, KeggReactionPathwayInDB.reaction_id),
}


async def _link_pairs(session: AsyncSession, source: str, target: str, ids: list[str] | None) -> list[tuple[str, str]]:
    """source 库 → target 库的关联对；ids 为 None 表示整库"""
    if source == target:
        raise kegg_bad_request(f"cannot link {source} to itself")
    if {source, target} == {"compound", "brite"}:
        # 化合物 ↔ BRITE：经叶子节点归到所在的层级（去重）
        compound_column = col(KeggCompoundBriteInDB.compound_id)
        brite_column = col(KeggBriteNodeInDB.brite_id)
        left, right = (compound_column, brite_column) if source == "compound" else (brite_column, compound_column)
        stmt = (
            select(left, right)
            .select_from(KeggCompoundBriteInDB)
            .join(KeggBriteNodeInDB, col(KeggBriteNodeInDB.id) == col(KeggCompoundBriteInDB.node_id))
            .distinct()
        )
    else:
        columns = _LINK_COLUMNS.get((source, target))
        if columns is None:
            raise kegg_bad_request(f"no links between {source} and {target}")
        left, right = col(columns[0]), col(columns[1])
        stmt = select(left, right)
    if ids is not None:
        stmt = stmt.where(left.in_(ids))
    rows = (await session.exec(stmt.order_by(left, right))).all()
    return [(row[0], row[1]) for row in rows]


async def link_entries(session: AsyncSession, target_db: str, source: str) -> KeggLinkResponse:
    """link/<target_db>/<source_db>（整库）或 link/<target_db>/<dbentries>（指定条目，可混合多个库）"""
    target = _resolve_database(target_db)
    source_database = database_of(source)
    groups: dict[str, list[str] | None]
    if source_database is not None:
        groups = {source_database: None}
    else:
        groups = dict(_group_ids(_parse_entries_or_400(source, MAX_LINK_ENTRIES)))
    pairs: list[tuple[str, str]] = []
    for database, ids in groups.items():
        pairs.extend(await _link_pairs(session, database, target, ids))
    pairs.sort()
    return KeggLinkResponse(links=[KeggLink(source=left, target=right) for left, right in pairs])
