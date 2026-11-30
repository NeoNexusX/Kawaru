"""KEGG 参考库单元测试（无需 DB / Redis / 真实数据，纯本地逻辑）

覆盖：
- 接口参数解析（条目 ID、关键词、分子式、质量）与官方语义的对齐
- 导入前对 kegg-<版本>/ 目录的校验（manifest、列结构、行数、引用完整性、ID 格式、通路图）
- 参考库表不进 Alembic 的 metadata；表结构指纹稳定

运行：
    uv run pytest tests/test_kegg_unit.py -v
"""
from __future__ import annotations

import hashlib
import json
import sqlite3
from pathlib import Path
from typing import Any

import pytest
from sqlmodel import SQLModel

from api_services.kegg_service import (
    database_of,
    formula_components,
    formula_is_exact,
    formula_matches,
    parse_entries,
    parse_entry,
    parse_formula_query,
    parse_keywords,
    parse_mass_query,
)
from models.refdb_base import RefdbModel
from tools.kegg_import import KEGG_SPEC, prepare
from tools.refdb_common import schema_fingerprint

# 与 kegg.sqlite 的 schema.sql 一致（列名、顺序、引用关系）
KEGG_DDL = """
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE compound (id TEXT PRIMARY KEY, name TEXT, synonyms TEXT, formula TEXT, exact_mass REAL, mol_weight REAL, comment TEXT);
CREATE TABLE reaction (id TEXT PRIMARY KEY, name TEXT, definition TEXT, equation TEXT, remark TEXT, comment TEXT);
CREATE TABLE pathway (id TEXT PRIMARY KEY, name TEXT, class TEXT, description TEXT);
CREATE TABLE pathway_image (pathway_id TEXT PRIMARY KEY REFERENCES pathway(id), rel_path TEXT NOT NULL,
    width INTEGER NOT NULL, height INTEGER NOT NULL, bytes INTEGER NOT NULL, sha256 TEXT NOT NULL);
CREATE TABLE brite (id TEXT PRIMARY KEY, name TEXT, title TEXT, category TEXT);
CREATE TABLE brite_node (id INTEGER PRIMARY KEY, brite_id TEXT NOT NULL REFERENCES brite(id),
    parent_id INTEGER REFERENCES brite_node(id), level INTEGER, ord INTEGER, name TEXT, entry_id TEXT, entry_type TEXT);
CREATE TABLE compound_pathway (compound_id TEXT NOT NULL REFERENCES compound(id),
    pathway_id TEXT NOT NULL REFERENCES pathway(id), PRIMARY KEY (compound_id, pathway_id));
CREATE TABLE compound_reaction (compound_id TEXT NOT NULL REFERENCES compound(id),
    reaction_id TEXT NOT NULL REFERENCES reaction(id), PRIMARY KEY (compound_id, reaction_id));
CREATE TABLE reaction_pathway (reaction_id TEXT NOT NULL REFERENCES reaction(id),
    pathway_id TEXT NOT NULL REFERENCES pathway(id), PRIMARY KEY (reaction_id, pathway_id));
CREATE TABLE compound_brite (compound_id TEXT NOT NULL REFERENCES compound(id),
    node_id INTEGER NOT NULL REFERENCES brite_node(id), PRIMARY KEY (compound_id, node_id));
"""
VERSION = "2026-11-18"
PNG = b"\x89PNG\r\n\x1a\n" + b"0" * 32


def _rows() -> dict[str, list[tuple[Any, ...]]]:
    return {
        "compound": [("C00031", "D-Glucose", "D-Glucose; Dextrose", "C6H12O6", 180.0634, 180.16, "")],
        "reaction": [("R00010", "trehalose glucohydrolase", "Trehalose + H2O <=> 2 D-Glucose", "C01083 + C00001 <=> 2 C00031", "", "")],
        "pathway": [("map00010", "Glycolysis / Gluconeogenesis", "Metabolism; Carbohydrate metabolism", "")],
        "pathway_image": [("map00010", "image/pathway/map00010.png", 1, 1, len(PNG), hashlib.sha256(PNG).hexdigest())],
        "brite": [("br08001", "Biochemical compound", "Biochemical compound", "D")],
        "brite_node": [
            (1, "br08001", None, 0, 0, "Carbohydrates", None, None),
            (2, "br08001", 1, 1, 0, "D-Glucose", "C00031", "compound"),
        ],
        "compound_pathway": [("C00031", "map00010")],
        "compound_reaction": [("C00031", "R00010")],
        "reaction_pathway": [("R00010", "map00010")],
        "compound_brite": [("C00031", 2)],
    }


def _make_kegg_dir(
    root: Path,
    *,
    rows: dict[str, list[tuple[Any, ...]]] | None = None,
    meta_overrides: dict[str, str] | None = None,
    manifest_version: str = VERSION,
    image: bytes | None = PNG,
) -> Path:
    """按真实布局造一个 kegg-<版本>/ 目录：kegg.sqlite（meta 计数自动与行数一致）+ manifest.json + raw/ 下的通路图"""
    data = rows or _rows()
    version_dir = root / f"kegg-{VERSION}"
    version_dir.mkdir(parents=True)
    conn = sqlite3.connect(version_dir / "kegg.sqlite")
    try:
        conn.executescript(KEGG_DDL)
        for table, values in data.items():
            if values:
                placeholders = ", ".join("?" * len(values[0]))
                conn.executemany(f"INSERT INTO {table} VALUES ({placeholders})", values)
        meta = {f"{table}_count": str(len(values)) for table, values in data.items()}
        meta |= {"built_at": "2026-11-30T15:53:27+08:00", "kegg_release": "kegg\n\tcompound    19,692  2026/11/16"}
        meta |= meta_overrides or {}
        conn.executemany("INSERT INTO meta VALUES (?, ?)", list(meta.items()))
        conn.commit()
    finally:
        conn.close()
    (version_dir / "manifest.json").write_text(json.dumps({"dataset": "kegg", "version": manifest_version}), encoding="utf-8")
    if image is not None:
        image_path = version_dir / "raw" / "image" / "pathway" / "map00010.png"
        image_path.parent.mkdir(parents=True)
        image_path.write_bytes(image)
    return version_dir


class TestEntryParsing:
    """条目 ID：官方前缀可选、大小写不敏感、输出官方写法、+ 连接、上限与官方一致"""

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("C00031", ("compound", "C00031")),
            ("c00031", ("compound", "C00031")),
            ("cpd:C00031", ("compound", "C00031")),
            ("R00010", ("reaction", "R00010")),
            ("rn:r00010", ("reaction", "R00010")),
            ("map00010", ("pathway", "map00010")),
            ("path:MAP00010", ("pathway", "map00010")),
            ("br08001", ("brite", "br08001")),
            ("br:BR08001", ("brite", "br08001")),
        ],
    )
    def test_valid(self, raw: str, expected: tuple[str, str]) -> None:
        assert parse_entry(raw) == expected

    @pytest.mark.parametrize("raw", ["", "C0003", "C000311", "C00031x", "K00001", "hsa00010", "cpd:R00010", "xx:C00031"])
    def test_invalid(self, raw: str) -> None:
        with pytest.raises(ValueError):
            parse_entry(raw)

    def test_multiple_entries(self) -> None:
        assert parse_entries("C00031+R00010+C00031", 10) == [("compound", "C00031"), ("reaction", "R00010")]
        with pytest.raises(ValueError):
            parse_entries("+".join(f"C{n:05d}" for n in range(11)), 10)
        with pytest.raises(ValueError):
            parse_entries("++", 10)

    def test_database_aliases(self) -> None:
        assert [database_of(name) for name in ("cpd", "RN", "path", "br", "compound")] == [
            "compound",
            "reaction",
            "pathway",
            "brite",
            "compound",
        ]
        assert database_of("drug") is None


class TestFindParsing:
    """find 的关键词 / 分子式 / 质量语义与官方一致"""

    def test_keywords(self) -> None:
        assert parse_keywords("shiga+toxin") == ["shiga", "toxin"]
        assert parse_keywords('"shiga toxin"+a+b') == ["shiga toxin", "a", "b"]
        assert parse_keywords("  +glucose+ ") == ["glucose"]

    def test_formula_partial_match(self) -> None:
        query = parse_formula_query("O5C7")
        assert query == {"O": 5, "C": 7}
        assert formula_matches(formula_components("C7H10O5"), query)
        assert not formula_matches(formula_components("C17H10O5"), query)  # C17 不是 C7
        assert not formula_matches(formula_components("C7H10O50"), query)  # O50 不是 O5
        assert formula_matches(formula_components("CH4"), parse_formula_query("CH4"))
        assert not formula_matches(formula_components("CoH4"), parse_formula_query("CH4"))  # Co 不是 C

    @pytest.mark.parametrize(
        ("formula", "query", "matched"),
        [
            # 以下与官方 find/compound/<query>/formula 的实测结果一致：按 "." 与括号拆成组分，某一个组分包含全部查询元素才算
            ("C2H4NO2R(C2H2NOR)n", "C2H2NOR", True),  # 聚合物的重复单元
            ("C6H12O6(C12H20O10)n", "C6H12O6", True),
            ("MgSO4. 7H2O", "H2O", True),  # 水合物，倍数忽略
            ("H2O(C6H10O5)n", "C6H12O6", False),  # 不跨组分累加
            ("C13H10N4O5. C6H8N2O", "C6H10O5", False),  # 元素分散在两个组分
            ("C5H11NO4S(CH2)n", "H2SO4", False),
        ],
    )
    def test_formula_components(self, formula: str, query: str, matched: bool) -> None:
        assert formula_matches(formula_components(formula), parse_formula_query(query)) is matched

    def test_formula_exact(self) -> None:
        query = parse_formula_query("H12C6O6")
        assert formula_is_exact(formula_components("C6H12O6"), query)
        assert not formula_is_exact(formula_components("C6H12O6S"), query)  # 部分匹配，排在完全相同的后面
        assert not formula_is_exact(formula_components("C6H12O6(C12H20O10)n"), query)

    @pytest.mark.parametrize("raw", ["", "c6h12o6", "C6H12O6)", "C0", "Glucose"])
    def test_formula_invalid(self, raw: str) -> None:
        with pytest.raises(ValueError):
            parse_formula_query(raw)

    def test_mass_rounding_and_range(self) -> None:
        assert parse_mass_query("174.05") == pytest.approx((174.045, 174.055, False))
        assert parse_mass_query("180") == pytest.approx((179.5, 180.5, False))
        assert parse_mass_query("300-310") == (300.0, 310.0, True)

    @pytest.mark.parametrize("raw", ["", "abc", "-5", "310-300", "1.2.3"])
    def test_mass_invalid(self, raw: str) -> None:
        with pytest.raises(ValueError):
            parse_mass_query(raw)


class TestPrepare:
    """导入前校验 kegg-<版本>/ 目录"""

    def test_good_dir(self, tmp_path: Path) -> None:
        prepared = prepare(_make_kegg_dir(tmp_path), VERSION, check_files=True)
        try:
            assert prepared.expected_rows["kegg_brite_node"] == 2
            assert prepared.release_row["counts"]["compound"] == 1
            assert prepared.release_row["upstream_release"].startswith("kegg")
            pathway = list(prepared.row_source("kegg_pathway"))
            assert pathway == [
                {"id": "map00010", "name": "Glycolysis / Gluconeogenesis", "class": "Metabolism; Carbohydrate metabolism", "description": ""}
            ]
        finally:
            prepared.close()

    def test_manifest_version_mismatch(self, tmp_path: Path) -> None:
        with pytest.raises(ValueError, match="manifest.version"):
            prepare(_make_kegg_dir(tmp_path, manifest_version="2025-01-01"), VERSION, check_files=False)

    def test_count_mismatch(self, tmp_path: Path) -> None:
        with pytest.raises(ValueError, match="compound_count"):
            prepare(_make_kegg_dir(tmp_path, meta_overrides={"compound_count": "2"}), VERSION, check_files=False)

    def test_value_too_long(self, tmp_path: Path) -> None:
        rows = _rows()
        rows["compound"][0] = ("C00031", "D-Glucose", "D-Glucose", "C" * 129, 180.0634, 180.16, "")  # formula 列宽 128
        with pytest.raises(ValueError, match=r"compound\.formula 最长 129"):
            prepare(_make_kegg_dir(tmp_path, rows=rows), VERSION, check_files=False)

    def test_null_in_required_column(self, tmp_path: Path) -> None:
        rows = _rows()
        rows["compound"][0] = ("C00031", "D-Glucose", None, "C6H12O6", 180.0634, 180.16, "")  # synonyms 非空
        with pytest.raises(ValueError, match=r"compound\.synonyms 有 1 个 NULL"):
            prepare(_make_kegg_dir(tmp_path, rows=rows), VERSION, check_files=False)

    def test_dangling_reference(self, tmp_path: Path) -> None:
        rows = _rows()
        rows["compound_pathway"].append(("C00031", "map99999"))
        with pytest.raises(ValueError, match="引用完整性"):
            prepare(_make_kegg_dir(tmp_path, rows=rows), VERSION, check_files=False)

    def test_bad_id(self, tmp_path: Path) -> None:
        rows = _rows()
        rows["compound"].append(("X00002", "Unknown", "Unknown", "", None, None, ""))
        with pytest.raises(ValueError, match="ID 格式"):
            prepare(_make_kegg_dir(tmp_path, rows=rows), VERSION, check_files=False)

    def test_image_checked(self, tmp_path: Path) -> None:
        tampered = b"\x00" * len(PNG)  # 大小相同、内容不同：只有 sha256 能发现
        with pytest.raises(ValueError, match="sha256"):
            prepare(_make_kegg_dir(tmp_path, image=tampered), VERSION, check_files=True)

    def test_image_missing(self, tmp_path: Path) -> None:
        version_dir = _make_kegg_dir(tmp_path, image=None)
        with pytest.raises(ValueError, match="缺少通路图"):
            prepare(version_dir, VERSION, check_files=True)
        prepare(version_dir, VERSION, check_files=False).close()  # 不检查文件时只校验 sqlite


class TestSchema:
    def test_refdb_tables_not_in_alembic_metadata(self) -> None:
        names = {table.name for table in KEGG_SPEC.tables}
        assert names <= set(RefdbModel.metadata.tables)
        assert not names & set(SQLModel.metadata.tables)

    def test_fingerprint_stable_and_sensitive(self) -> None:
        assert schema_fingerprint(KEGG_SPEC.tables) == schema_fingerprint(KEGG_SPEC.tables)
        assert schema_fingerprint(KEGG_SPEC.tables) != schema_fingerprint(KEGG_SPEC.tables[:-1])
