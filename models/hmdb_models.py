#########################
# HMDB Models - HMDB 代谢物索引（参考库 kawaru_refdb 中的两张表）
#   - hmdb_release     当前导入的数据版本（恒为单行），附表结构指纹
#   - hmdb_metabolite  accession → XML 相对路径（rel_path 相对版本目录，与 hmdb.sqlite 完全一致）
# 说明：
#   - 表在参考库里，由 tools/refdb_sync.py 导入时自动建库建表并原子切换，不归 Alembic 管（见 models/refdb_base.py）
#   - 与 SI 注释库 annotation_entry（业务库）相互独立、互不引用
#   - XML 正文不入库，在服务器本地磁盘：{refdb.data_root}/hmdb-{version}/{rel_path}
#########################
from __future__ import annotations

import re
from datetime import datetime

from sqlmodel import Field

from models.refdb_base import REL_PATH_MAX_LENGTH, RefdbModel
from tools.time_tools import utc_time

# 库内 accession：HMDB + 7 位数字（HMDB 4.0 起的现行格式）
ACCESSION_RE = re.compile(r"HMDB[0-9]{7}")
# 接口入参：大小写不敏感，兼容 HMDB 4.0 之前的 5 位旧号（HMDB00001 ≡ HMDB0000001）。
# 带 ^$ 锚点：FastAPI 路径参数校验按"搜索"语义匹配，不加锚点会放行带前后缀的输入
ACCESSION_INPUT_PATTERN = r"^[Hh][Mm][Dd][Bb]([0-9]{5}|[0-9]{7})$"
_ACCESSION_INPUT_RE = re.compile(ACCESSION_INPUT_PATTERN)


def normalize_accession(raw: str) -> str | None:
    """接口入参规范化为库内格式（HMDB + 7 位数字）；格式非法返回 None。

    5 位旧号左补零即可：HMDB 4.0 把 HMDB00001 改成 HMDB0000001，数字本身不变。
    一律用 fullmatch：re 的 $ 允许匹配到末尾换行之前，"HMDB0000001\\n" 会被 match 放行。
    """
    match = _ACCESSION_INPUT_RE.fullmatch(raw.strip())
    if match is None:
        return None
    return f"HMDB{match.group(1).zfill(7)}"


class HmdbReleaseInDB(RefdbModel, table=True):
    """当前导入的 HMDB 数据版本（表名 hmdb_release，恒为单行）

    - 字段对应 hmdb.sqlite 的 meta 表（dataset / version / metabolite_count / built_at）
    - 与索引在同一次原子切换里生效：接口按库里的 version 拼目录，换版本只需"放新目录 + 同步"
    - schema_hash 是导入时的表结构指纹：代码改了表结构，下次同步会自动重建
    """

    __tablename__ = "hmdb_release"  # type: ignore

    version: str = Field(primary_key=True, max_length=32, description="数据版本（目录 hmdb-<version>）")
    dataset: str = Field(max_length=64, description="数据集名（hmdb_metabolites）")
    metabolite_count: int = Field(description="代谢物条数（导入时与 hmdb_metabolite 实际行数核对一致）")
    built_at: datetime | None = Field(default=None, description="hmdb.sqlite 构建时间（meta.built_at，转 UTC）")
    schema_hash: str = Field(max_length=64, description="导入时的表结构指纹（sha256）")
    imported_at: datetime = Field(default_factory=utc_time, description="导入时间（UTC）")


class HmdbMetaboliteInDB(RefdbModel, table=True):
    """HMDB 代谢物索引（表名 hmdb_metabolite）：accession → XML 相对路径

    - accession 作主键：按 ID 取 XML 走聚簇索引一次命中，不需要二级索引
    - 只存主 accession；接口入参中的 5 位旧号先规范化再查（normalize_accession）
    """

    __tablename__ = "hmdb_metabolite"  # type: ignore

    accession: str = Field(primary_key=True, max_length=16, description="HMDB 主 accession（HMDB + 7 位数字）")
    rel_path: str = Field(
        max_length=REL_PATH_MAX_LENGTH,
        description="XML 相对版本目录的路径（如 metabolites/000/HMDB0000001.xml）",
    )
