#########################
# KEGG 数据集（参考库导入）
# 职责: 校验 kegg-<版本>/ 目录（kegg.sqlite + manifest.json + raw/image/pathway/*.png），产出 11 张 kegg_ 表的数据
# 说明:
#   - kegg.sqlite 的表与 kegg_ 表一一对应、列名一致（源表名 = 去掉 kegg_ 前缀），按主键顺序逐表直拷
#   - 版本号取 manifest.json（kegg.sqlite 的 meta 里没有 version），必须与目录名 kegg-<版本> 一致
#   - 通路图不入库：只校验 pathway_image 记录的文件在 raw/ 下、大小与 sha256 一致，接口从磁盘读
#   - 建库建表、写入与原子切换由 tools/refdb_common.py 统一完成；命令行入口见 tools/refdb_sync.py
#########################
from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any

from sqlalchemy import Table

from models.kegg_models import (
    KeggBriteInDB,
    KeggBriteNodeInDB,
    KeggCompoundBriteInDB,
    KeggCompoundInDB,
    KeggCompoundPathwayInDB,
    KeggCompoundReactionInDB,
    KeggPathwayImageInDB,
    KeggPathwayInDB,
    KeggReactionInDB,
    KeggReactionPathwayInDB,
    KeggReleaseInDB,
)
from models.refdb_base import is_safe_rel_path
from tools.refdb_common import (
    DatasetSpec,
    PreparedImport,
    check_columns,
    check_values_fit,
    count_rows,
    file_sha256,
    iter_source_rows,
    open_readonly,
    parse_built_at,
    table_of,
)

SQLITE_NAME = "kegg.sqlite"
MANIFEST_NAME = "manifest.json"
EXPECTED_DATASET = "kegg"
IMAGE_ROOT = "raw"  # pathway_image.rel_path 相对 raw/
FK_EXAMPLES = 5

RELEASE_TABLE = table_of(KeggReleaseInDB)
# 写入顺序：实体 → 层级 → 关联（无外键，顺序只影响可读性）
DATA_TABLES: tuple[Table, ...] = tuple(
    table_of(model)
    for model in (
        KeggCompoundInDB,
        KeggReactionInDB,
        KeggPathwayInDB,
        KeggPathwayImageInDB,
        KeggBriteInDB,
        KeggBriteNodeInDB,
        KeggCompoundPathwayInDB,
        KeggCompoundReactionInDB,
        KeggReactionPathwayInDB,
        KeggCompoundBriteInDB,
    )
)
# 实体主键须符合官方 ID 规则（源表名 → GLOB）
ID_GLOBS = {
    "compound": "C[0-9][0-9][0-9][0-9][0-9]",
    "reaction": "R[0-9][0-9][0-9][0-9][0-9]",
    "pathway": "map[0-9][0-9][0-9][0-9][0-9]",
    "brite": "br[0-9][0-9][0-9][0-9][0-9]",
}


def source_name(table: Table) -> str:
    """目标表 → 源表名（kegg_compound → compound）"""
    return table.name.removeprefix("kegg_")


def read_manifest(version_dir: Path, version: str) -> dict[str, Any]:
    """manifest.json：dataset 必须是 kegg，version 必须与目录名一致"""
    path = version_dir / MANIFEST_NAME
    try:
        manifest = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        raise ValueError(f"读取 {path} 失败：{exc}") from exc
    if manifest.get("dataset") != EXPECTED_DATASET:
        raise ValueError(f"manifest.dataset 不符：期望 {EXPECTED_DATASET}，实际 {manifest.get('dataset')!r}")
    if manifest.get("version") != version:
        raise ValueError(f"目录版本 {version!r} 与 manifest.version {manifest.get('version')!r} 不一致")
    return manifest


def read_meta(conn: sqlite3.Connection) -> dict[str, str]:
    try:
        return {str(key): str(value) for key, value in conn.execute("SELECT key, value FROM meta") if value is not None}
    except sqlite3.Error as exc:
        raise ValueError(f"读取 meta 表失败：{exc}") from exc


def validate_tables(conn: sqlite3.Connection, meta: dict[str, str]) -> dict[str, int]:
    """逐表校验列结构、取值（非空 / 列宽）、行数（= meta.<表>_count），再查引用完整性与 ID 格式；返回 源表名 → 行数"""
    counts: dict[str, int] = {}
    for table in DATA_TABLES:
        source = source_name(table)
        check_columns(conn, source, table)
        check_values_fit(conn, source, table)
        actual = count_rows(conn, source)
        declared = meta.get(f"{source}_count")
        if declared is None or not declared.isdigit() or int(declared) != actual:
            raise ValueError(f"源表 {source} 实际 {actual} 行，与 meta.{source}_count={declared!r} 不符")
        counts[source] = actual

    # 源 schema 声明了 REFERENCES：foreign_key_check 能精确找出悬空引用（只读连接上也能执行）
    violations = conn.execute("PRAGMA foreign_key_check").fetchmany(FK_EXAMPLES)
    if violations:
        raise ValueError(f"引用完整性校验失败（表, rowid, 被引用表, fk 序号），例如：{violations}")

    for source, pattern in ID_GLOBS.items():
        bad = conn.execute(f'SELECT id FROM "{source}" WHERE id NOT GLOB ? LIMIT 1', (pattern,)).fetchone()
        if bad is not None:
            raise ValueError(f"源表 {source} 的 ID 格式不符合 {pattern}：{bad[0]!r}")
    return counts


def verify_images(conn: sqlite3.Connection, version_dir: Path, check_files: bool) -> None:
    """pathway_image：路径必须安全且文件名为 <通路ID>.png；check_files 时再核对文件存在、大小与 sha256"""
    rows = conn.execute("SELECT pathway_id, rel_path, bytes, sha256 FROM pathway_image ORDER BY pathway_id").fetchall()
    if check_files:
        print(f"[kegg] 核对通路图：{version_dir / IMAGE_ROOT}/<rel_path>（{len(rows)} 张）...", flush=True)
    for pathway_id, rel_path, size, sha256 in rows:
        if not is_safe_rel_path(rel_path, f"{pathway_id}.png"):
            raise ValueError(f"通路图路径非法：{pathway_id} → {rel_path!r}")
        if not check_files:
            continue
        path = version_dir / IMAGE_ROOT / rel_path
        if not path.is_file():
            raise ValueError(f"缺少通路图：{path}")
        if path.stat().st_size != size:
            raise ValueError(f"通路图大小不符：{path}（实际 {path.stat().st_size}，记录 {size}）")
        if file_sha256(path) != sha256:
            raise ValueError(f"通路图 sha256 不符：{path}")


def prepare(version_dir: Path, version: str, check_files: bool) -> PreparedImport:
    """校验 kegg-<版本>/ 目录；通过后返回待写入的数据（不通过抛 ValueError）"""
    read_manifest(version_dir, version)
    conn = open_readonly(version_dir / SQLITE_NAME)
    try:
        meta = read_meta(conn)
        counts = validate_tables(conn, meta)
        verify_images(conn, version_dir, check_files)
    except BaseException:
        conn.close()
        raise

    tables_by_name = {table.name: table for table in DATA_TABLES}

    def row_source(table_name: str):
        table = tables_by_name[table_name]
        return iter_source_rows(conn, source_name(table), table)

    release_row = {
        "version": version,
        "dataset": EXPECTED_DATASET,
        "built_at": parse_built_at(meta.get("built_at")),
        "upstream_release": meta.get("kegg_release", ""),
        "counts": counts,
    }
    return PreparedImport(
        release_row=release_row,
        expected_rows={table.name: counts[source_name(table)] for table in DATA_TABLES},
        row_source=row_source,
        summary=(
            f"version={version}，化合物 {counts['compound']}、反应 {counts['reaction']}、通路 {counts['pathway']}、"
            f"BRITE {counts['brite']} 棵 / {counts['brite_node']} 节点，共 {sum(counts.values())} 行"
            f"{'，通路图齐全' if check_files else ''}"
        ),
        close=conn.close,
    )


KEGG_SPEC = DatasetSpec(
    name="kegg",
    marker=SQLITE_NAME,
    tables=(*DATA_TABLES, RELEASE_TABLE),
    release_table=RELEASE_TABLE,
    prepare=prepare,
)
