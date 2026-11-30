#########################
# HMDB 数据集（参考库导入）
# 职责: 校验 hmdb-<版本>/ 目录（hmdb.sqlite + metabolites/ 下的 XML），产出待写入 hmdb_release / hmdb_metabolite 的数据
# 说明:
#   - 只读打开 hmdb.sqlite（不改源文件）；XML 不入库，接口按 rel_path 从磁盘读
#   - 建库建表、写入与原子切换由 tools/refdb_common.py 统一完成；命令行入口见 tools/refdb_sync.py
#########################
from __future__ import annotations

import sqlite3
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from models.hmdb_models import ACCESSION_RE, HmdbMetaboliteInDB, HmdbReleaseInDB
from models.refdb_base import is_safe_rel_path, is_safe_version
from tools.refdb_common import (
    DatasetSpec,
    PreparedImport,
    open_readonly,
    parse_built_at,
    table_of,
)

SQLITE_NAME = "hmdb.sqlite"
EXPECTED_DATASET = "hmdb_metabolites"
REQUIRED_META_KEYS = ("dataset", "version", "metabolite_count")
MISSING_EXAMPLES = 10

RELEASE_TABLE = table_of(HmdbReleaseInDB)
METABOLITE_TABLE = table_of(HmdbMetaboliteInDB)


def read_release(conn: sqlite3.Connection) -> dict[str, Any]:
    """读取并校验 meta 表，产出 hmdb_release 的一行（schema_hash / imported_at 由框架填）；不通过抛 ValueError"""
    try:
        # 跳过 NULL：str(None) == "None" 会冒充成合法的 version，交给下面的必填检查拦截
        meta = {
            str(key): str(value)
            for key, value in conn.execute("SELECT key, value FROM meta")
            if value is not None
        }
    except sqlite3.Error as exc:
        raise ValueError(f"读取 meta 表失败：{exc}") from exc

    missing = [key for key in REQUIRED_META_KEYS if not meta.get(key, "").strip()]
    if missing:
        raise ValueError(f"meta 缺少必填键：{missing}")

    dataset = meta["dataset"].strip()
    if dataset != EXPECTED_DATASET:
        raise ValueError(f"dataset 不符：期望 {EXPECTED_DATASET}，实际 {dataset!r}")

    version = meta["version"].strip()
    if not is_safe_version(version):
        raise ValueError(f"version 非法 {version!r}（要作目录名：只允许字母数字 . _ -，字母数字开头，最长 32）")

    try:
        metabolite_count = int(meta["metabolite_count"])
    except ValueError as exc:
        raise ValueError(f"metabolite_count 不是整数：{meta['metabolite_count']!r}") from exc
    if metabolite_count <= 0:
        raise ValueError(f"metabolite_count 必须为正数：{metabolite_count}")

    return {
        "version": version,
        "dataset": dataset,
        "metabolite_count": metabolite_count,
        "built_at": parse_built_at(meta.get("built_at")),
    }


def iter_rows(conn: sqlite3.Connection) -> Iterator[dict[str, str]]:
    """逐行读取并校验 metabolite 表（按 accession 升序 = InnoDB 主键顺序）；校验失败抛 ValueError（带行号）"""
    try:
        cursor = conn.execute("SELECT accession, rel_path FROM metabolite ORDER BY accession")
    except sqlite3.Error as exc:
        raise ValueError(f"读取 metabolite 表失败：{exc}") from exc

    seen: set[str] = set()
    for row_no, (accession, rel_path) in enumerate(cursor, start=1):
        if not isinstance(accession, str) or ACCESSION_RE.fullmatch(accession) is None:
            raise ValueError(f"第 {row_no} 行：accession 非法 {accession!r}（期望 HMDB + 7 位数字）")
        if accession in seen:
            raise ValueError(f"第 {row_no} 行：accession 重复 {accession}")
        seen.add(accession)
        if not isinstance(rel_path, str) or not is_safe_rel_path(rel_path, f"{accession}.xml"):
            raise ValueError(
                f"第 {row_no} 行：rel_path 非法 {rel_path!r}"
                f"（须为相对路径、不含 . / ..、字符限字母数字 . _ - /、文件名为 {accession}.xml）"
            )
        yield {"accession": accession, "rel_path": rel_path}


def validate_source(conn: sqlite3.Connection) -> dict[str, Any]:
    """完整校验 sqlite（meta + 全部行 + 行数一致），通过后返回 hmdb_release 的一行；不通过抛 ValueError"""
    release = read_release(conn)
    count = sum(1 for _ in iter_rows(conn))
    if count != release["metabolite_count"]:
        raise ValueError(
            f"行数不符：meta.metabolite_count={release['metabolite_count']}，metabolite 表实际 {count} 行"
        )
    return release


def find_missing_files(conn: sqlite3.Connection, version_dir: Path) -> tuple[int, list[str]]:
    """逐个 stat：返回 (缺失个数, 前 MISSING_EXAMPLES 个缺失的 rel_path)"""
    missing = 0
    examples: list[str] = []
    for row in iter_rows(conn):
        if not (version_dir / row["rel_path"]).is_file():
            missing += 1
            if len(examples) < MISSING_EXAMPLES:
                examples.append(row["rel_path"])
    return missing, examples


def prepare(version_dir: Path, version: str, check_files: bool) -> PreparedImport:
    """校验 hmdb-<版本>/ 目录；通过后返回待写入的数据（不通过抛 ValueError）"""
    conn = open_readonly(version_dir / SQLITE_NAME)
    try:
        release = validate_source(conn)
        if release["version"] != version:
            raise ValueError(f"目录版本 {version!r} 与 meta.version {release['version']!r} 不一致")
        if check_files:
            print(f"[hmdb] 检查 XML 文件：{version_dir}/<rel_path> ...", flush=True)
            missing, examples = find_missing_files(conn, version_dir)
            if missing:
                raise ValueError(f"缺少 {missing} 个 XML 文件，例如：{', '.join(examples)}")
    except BaseException:
        conn.close()
        raise

    count = release["metabolite_count"]
    return PreparedImport(
        release_row=release,
        expected_rows={METABOLITE_TABLE.name: count},
        row_source=lambda _table_name: iter_rows(conn),
        summary=f"dataset={release['dataset']} version={version}，{count} 条{'，XML 齐全' if check_files else ''}",
        close=conn.close,
    )


HMDB_SPEC = DatasetSpec(
    name="hmdb",
    marker=SQLITE_NAME,
    tables=(RELEASE_TABLE, METABOLITE_TABLE),
    release_table=RELEASE_TABLE,
    prepare=prepare,
)
