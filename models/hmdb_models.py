#########################
# HMDB Models - HMDB 代谢物索引库
# 两张表（与 SI 注释库 annotation_entry 相互独立、互不引用）：
#   - hmdb_release     当前导入的数据版本（恒为单行）；version 同时是磁盘上的版本目录名
#   - hmdb_metabolite  accession → XML 相对路径（rel_path 相对版本目录，与 hmdb.sqlite 完全一致）
# 说明：
#   - 数据来自离线构建的 hmdb.sqlite（meta + metabolite），由 tools/hmdb_import.py 单事务全量替换导入
#   - XML 正文不入库，放在后端服务器本地磁盘：{storage.hmdb_xml_root}/{version}/{rel_path}
#   - 下方校验函数由导入工具（入库前）与查询服务（拼路径前）共用：version / rel_path 会拼进
#     文件系统路径，两道校验保证任何一段都越不出根目录
#########################
from __future__ import annotations

import re
from datetime import datetime

from sqlmodel import Field, SQLModel

from tools.time_tools import utc_time

# 库内 accession：HMDB + 7 位数字（HMDB 4.0 起的现行格式）
ACCESSION_RE = re.compile(r"HMDB[0-9]{7}")
# 接口入参：大小写不敏感，兼容 HMDB 4.0 之前的 5 位旧号（HMDB00001 ≡ HMDB0000001）。
# 带 ^$ 锚点：FastAPI 路径参数校验按"搜索"语义匹配，不加锚点会放行带前后缀的输入
ACCESSION_INPUT_PATTERN = r"^[Hh][Mm][Dd][Bb]([0-9]{5}|[0-9]{7})$"
_ACCESSION_INPUT_RE = re.compile(ACCESSION_INPUT_PATTERN)
# 版本号即目录名：单段、只含安全字符、首字符为字母数字（天然排除 "." 与 ".."），长度与列宽一致
VERSION_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,31}")
# rel_path 字符白名单（多段相对路径，段内只含字母数字与 . _ -）
_REL_PATH_CHARS_RE = re.compile(r"[A-Za-z0-9._/-]+")
REL_PATH_MAX_LENGTH = 255


def normalize_accession(raw: str) -> str | None:
    """接口入参规范化为库内格式（HMDB + 7 位数字）；格式非法返回 None。

    5 位旧号左补零即可：HMDB 4.0 把 HMDB00001 改成 HMDB0000001，数字本身不变。
    一律用 fullmatch：re 的 $ 允许匹配到末尾换行之前，"HMDB0000001\\n" 会被 match 放行。
    """
    match = _ACCESSION_INPUT_RE.fullmatch(raw.strip())
    if match is None:
        return None
    return f"HMDB{match.group(1).zfill(7)}"


def is_safe_version(version: str) -> bool:
    """version 能否安全地作为一段目录名。"""
    return VERSION_RE.fullmatch(version) is not None


def is_safe_rel_path(rel_path: str, accession: str | None = None) -> bool:
    """rel_path 能否安全地拼到版本目录下：相对路径、无空段 / . / ..、字符白名单、不超列宽。

    给了 accession 时还要求文件名恰为 {accession}.xml（防止索引错位指到别的条目）。
    """
    if not rel_path or len(rel_path) > REL_PATH_MAX_LENGTH:
        return False
    if _REL_PATH_CHARS_RE.fullmatch(rel_path) is None:
        return False
    parts = rel_path.split("/")
    # 开头的 "/"（绝对路径）与 "//" 都会切出空段
    if any(part in ("", ".", "..") for part in parts):
        return False
    return accession is None or parts[-1] == f"{accession}.xml"


class HmdbReleaseInDB(SQLModel, table=True):
    """当前导入的 HMDB 数据版本（表名 hmdb_release，恒为单行）

    - 字段对应 hmdb.sqlite 的 meta 表（dataset / version / metabolite_count / built_at）
    - version 与索引在同一事务里整体切换：接口按库里的 version 拼目录，
      换版本只需"拷新版本目录 + 重新导入"，不改配置、不重启
    """

    __tablename__ = "hmdb_release"  # type: ignore

    version: str = Field(primary_key=True, max_length=32, description="数据版本 = 版本目录名（如 2021-10-24）")
    dataset: str = Field(max_length=64, description="数据集名（hmdb_metabolites）")
    metabolite_count: int = Field(description="代谢物条数（导入时与 hmdb_metabolite 实际行数核对一致）")
    built_at: datetime | None = Field(default=None, description="hmdb.sqlite 构建时间（meta.built_at，转 UTC）")
    imported_at: datetime = Field(default_factory=utc_time, description="导入本库的时间（UTC）")


class HmdbMetaboliteInDB(SQLModel, table=True):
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
