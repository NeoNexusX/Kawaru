#########################
# KEGG Models - KEGG 参考数据（参考库 kawaru_refdb 中的 11 张 kegg_ 表）+ 接口响应模型
# 说明：
#   - 与 kegg.sqlite 的表一一对应（kegg_compound ↔ compound ……），列名、顺序、空串 / NULL 的用法都一致，
#     导入时按主键顺序逐表直拷（tools/kegg_import.py）
#   - 表由 tools/refdb_sync.py 导入时自动建库建表并原子切换，不归 Alembic 管（见 models/refdb_base.py）
#   - 索引一律显式命名：导入先建 <表>__new 再整体改名，显式名字在改名前后保持不变（MariaDB 索引名按表区分）
#   - 不建外键：整套表一起替换，引用完整性在导入时用 sqlite 的 PRAGMA foreign_key_check 校验
#   - 列宽按实测最大值留余量（名称最长 372 → 512；BRITE 节点名最长 791 → TEXT）
#########################
from __future__ import annotations

from datetime import datetime
from typing import Annotated, Literal

from pydantic import BaseModel
from pydantic import Field as ApiField
from sqlalchemy import JSON, Column, Double, Index, Integer, SmallInteger, String, Text
from sqlmodel import Field

from models.refdb_base import REL_PATH_MAX_LENGTH, RefdbModel
from tools.time_tools import utc_time

ID_LENGTH = 16
NAME_LENGTH = 512


#########################
# 表
#########################
class KeggReleaseInDB(RefdbModel, table=True):
    """当前导入的 KEGG 数据版本（表名 kegg_release，恒为单行），与数据在同一次原子切换里生效"""

    __tablename__ = "kegg_release"  # type: ignore

    version: str = Field(primary_key=True, max_length=32, description="数据版本（目录 kegg-<version>，取自 manifest.json）")
    dataset: str = Field(max_length=64, description="数据集名（kegg）")
    built_at: datetime | None = Field(default=None, description="kegg.sqlite 构建时间（meta.built_at，转 UTC）")
    upstream_release: str = Field(
        sa_column=Column(Text, nullable=False),
        description="抓取时 KEGG info/kegg 的原文快照（meta.kegg_release）",
    )
    counts: dict[str, int] = Field(
        sa_column=Column(JSON, nullable=False),
        description="各源表行数（键为源表名：compound / brite_node / compound_pathway ……）",
    )
    schema_hash: str = Field(max_length=64, description="导入时的表结构指纹（sha256）")
    imported_at: datetime = Field(default_factory=utc_time, description="导入时间（UTC）")


class KeggCompoundInDB(RefdbModel, table=True):
    """化合物（C00001）"""

    __tablename__ = "kegg_compound"  # type: ignore
    # 质量区间检索用；formula 只做 LIKE '%…%' 的子串匹配，用不上索引，不建
    __table_args__ = (
        Index("ix_kegg_compound_exact_mass", "exact_mass"),
        Index("ix_kegg_compound_mol_weight", "mol_weight"),
    )

    id: str = Field(primary_key=True, max_length=ID_LENGTH)
    name: str = Field(max_length=NAME_LENGTH, description="首个名称")
    synonyms: str = Field(sa_column=Column(Text, nullable=False), description="全部名称，以 '; ' 连接（含首个名称）")
    formula: str = Field(max_length=128, description="分子式；没有时为空串")
    exact_mass: float | None = Field(default=None, sa_column=Column(Double, nullable=True))
    mol_weight: float | None = Field(default=None, sa_column=Column(Double, nullable=True))
    comment: str = Field(sa_column=Column(Text, nullable=False))


class KeggReactionInDB(RefdbModel, table=True):
    """反应（R00001）"""

    __tablename__ = "kegg_reaction"  # type: ignore

    id: str = Field(primary_key=True, max_length=ID_LENGTH)
    name: str = Field(max_length=NAME_LENGTH, description="全部名称，以 '; ' 连接；可能为空串")
    definition: str = Field(sa_column=Column(Text, nullable=False))
    equation: str = Field(sa_column=Column(Text, nullable=False), description="以化合物 ID 书写的方程式")
    remark: str = Field(max_length=255)
    comment: str = Field(sa_column=Column(Text, nullable=False))


class KeggPathwayInDB(RefdbModel, table=True):
    """参考通路图（map00010）"""

    __tablename__ = "kegg_pathway"  # type: ignore

    id: str = Field(primary_key=True, max_length=ID_LENGTH)
    name: str = Field(max_length=NAME_LENGTH)
    # 列名是 class（与源表一致），Python 里 class 是关键字，属性名用 pathway_class
    pathway_class: str = Field(sa_column=Column("class", String(255), nullable=False))
    description: str = Field(sa_column=Column(Text, nullable=False))


class KeggPathwayImageInDB(RefdbModel, table=True):
    """通路图 PNG 索引：文件在 {refdb.data_root}/kegg-{version}/raw/{rel_path}"""

    __tablename__ = "kegg_pathway_image"  # type: ignore

    pathway_id: str = Field(primary_key=True, max_length=ID_LENGTH)
    rel_path: str = Field(max_length=REL_PATH_MAX_LENGTH, description="相对 raw/ 的路径（如 image/pathway/map00010.png）")
    width: int
    height: int
    bytes: int
    sha256: str = Field(max_length=64)


class KeggBriteInDB(RefdbModel, table=True):
    """BRITE 层级（br08001）"""

    __tablename__ = "kegg_brite"  # type: ignore

    id: str = Field(primary_key=True, max_length=ID_LENGTH)
    name: str = Field(max_length=255)
    title: str = Field(max_length=255)
    category: str = Field(max_length=8)


class KeggBriteNodeInDB(RefdbModel, table=True):
    """BRITE 树节点：id 沿用源库（全局编号，父节点编号恒小于子节点）"""

    __tablename__ = "kegg_brite_node"  # type: ignore
    # 整棵树 / 节点数都按 brite_id 查；父节点回溯走主键。化合物 → 叶子走 kegg_compound_brite，entry_id 上不建索引
    __table_args__ = (Index("ix_kegg_brite_node_parent", "brite_id", "parent_id"),)

    id: int = Field(sa_column=Column(Integer, primary_key=True, autoincrement=False))
    brite_id: str = Field(max_length=ID_LENGTH)
    parent_id: int | None = Field(default=None, sa_column=Column(Integer, nullable=True))
    level: int = Field(sa_column=Column(SmallInteger, nullable=False))
    ord: int = Field(description="同一父节点下的顺序")
    name: str = Field(sa_column=Column(Text, nullable=False))
    entry_id: str | None = Field(default=None, max_length=32, nullable=True, description="叶子对应的条目 ID")
    entry_type: str | None = Field(default=None, max_length=16, nullable=True, description="compound / drug / enzyme ……")


class KeggCompoundPathwayInDB(RefdbModel, table=True):
    """化合物 ↔ 通路"""

    __tablename__ = "kegg_compound_pathway"  # type: ignore
    __table_args__ = (Index("ix_kegg_compound_pathway_pathway", "pathway_id"),)

    compound_id: str = Field(primary_key=True, max_length=ID_LENGTH)
    pathway_id: str = Field(primary_key=True, max_length=ID_LENGTH)


class KeggCompoundReactionInDB(RefdbModel, table=True):
    """化合物 ↔ 反应（参与关系）"""

    __tablename__ = "kegg_compound_reaction"  # type: ignore
    __table_args__ = (Index("ix_kegg_compound_reaction_reaction", "reaction_id"),)

    compound_id: str = Field(primary_key=True, max_length=ID_LENGTH)
    reaction_id: str = Field(primary_key=True, max_length=ID_LENGTH)


class KeggReactionPathwayInDB(RefdbModel, table=True):
    """反应 ↔ 通路"""

    __tablename__ = "kegg_reaction_pathway"  # type: ignore
    __table_args__ = (Index("ix_kegg_reaction_pathway_pathway", "pathway_id"),)

    reaction_id: str = Field(primary_key=True, max_length=ID_LENGTH)
    pathway_id: str = Field(primary_key=True, max_length=ID_LENGTH)


class KeggCompoundBriteInDB(RefdbModel, table=True):
    """化合物 ↔ BRITE 叶子节点"""

    __tablename__ = "kegg_compound_brite"  # type: ignore
    __table_args__ = (Index("ix_kegg_compound_brite_node", "node_id"),)

    compound_id: str = Field(primary_key=True, max_length=ID_LENGTH)
    node_id: int = Field(sa_column=Column(Integer, primary_key=True, autoincrement=False))


#########################
# 接口响应模型（对照 KEGG 官方 REST API 的各操作）
#########################
class KeggInfo(BaseModel):
    """info/<database>"""

    database: str = ApiField(description="kegg（整体）或 compound / reaction / pathway / brite")
    version: str
    built_at: datetime | None
    imported_at: datetime
    entries: dict[str, int] = ApiField(description="条目数：kegg 为各源表行数，具体库只含该库")
    upstream_release: str = ApiField(description="KEGG 官方 release 快照：kegg 为全文，具体库为对应那一行")


class KeggListItem(BaseModel):
    id: str
    name: str


class KeggListResponse(BaseModel):
    """list/<database> 与 list/<dbentries>"""

    entries: list[KeggListItem]
    missing: list[str] = ApiField(default_factory=list, description="list/<dbentries> 中库里不存在的条目")


class KeggFindItem(BaseModel):
    id: str
    name: str
    formula: str | None = None
    exact_mass: float | None = None
    mol_weight: float | None = None


class KeggFindResponse(BaseModel):
    """find/<database>/<query>[/<option>]"""

    entries: list[KeggFindItem]


class KeggRef(BaseModel):
    id: str
    name: str


class KeggBritePath(BaseModel):
    id: str = ApiField(description="BRITE 层级 ID")
    name: str = ApiField(description="BRITE 层级名称")
    path: list[str] = ApiField(description="从根到叶子的节点名称")


class KeggCompoundEntry(BaseModel):
    database: Literal["compound"] = "compound"
    id: str
    name: str
    names: list[str]
    formula: str
    exact_mass: float | None
    mol_weight: float | None
    comment: str
    pathways: list[KeggRef]
    reactions: list[str]
    brite: list[KeggBritePath]


class KeggReactionEntry(BaseModel):
    database: Literal["reaction"] = "reaction"
    id: str
    name: str
    names: list[str]
    definition: str
    equation: str
    remark: str
    comment: str
    compounds: list[KeggRef]
    pathways: list[KeggRef]


class KeggPathwayImage(BaseModel):
    url: str = ApiField(description="通路图地址（get/<map>/image）")
    width: int
    height: int
    bytes: int


class KeggPathwayEntry(BaseModel):
    database: Literal["pathway"] = "pathway"
    id: str
    name: str
    pathway_class: str = ApiField(serialization_alias="class")
    description: str
    image: KeggPathwayImage | None
    compounds: list[KeggRef]
    reactions: list[str]


class KeggBriteEntry(BaseModel):
    database: Literal["brite"] = "brite"
    id: str
    name: str
    title: str
    category: str
    node_count: int = ApiField(description="节点总数；整棵树用 get/<br>/json")


KeggEntry = Annotated[
    KeggCompoundEntry | KeggReactionEntry | KeggPathwayEntry | KeggBriteEntry,
    ApiField(discriminator="database"),
]


class KeggGetResponse(BaseModel):
    """get/<dbentries>"""

    entries: list[KeggEntry]
    missing: list[str] = ApiField(description="请求中库里不存在的条目")


class KeggLink(BaseModel):
    source: str
    target: str


class KeggLinkResponse(BaseModel):
    """link/<target_db>/<source_db | dbentries>"""

    links: list[KeggLink]
