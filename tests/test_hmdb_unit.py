"""HMDB 代谢物索引单元测试（无需 DB / Redis / 真实 XML，纯本地逻辑）

覆盖：accession 规范化、version / rel_path 安全校验、XML 路径拼接、导入工具对 hmdb.sqlite 的解析校验。

运行：
    uv run pytest tests/test_hmdb_unit.py -v
"""
from __future__ import annotations

import sqlite3
from datetime import UTC, datetime
from pathlib import Path

import pytest

from api_services.hmdb_service import build_hmdb_xml_path
from models.hmdb_models import is_safe_rel_path, is_safe_version, normalize_accession
from tools.hmdb_import import (
    find_latest_version_dir,
    iter_rows,
    open_readonly,
    read_release,
    validate_source,
    verify_version_dir,
)

GOOD_META = {
    "dataset": "hmdb_metabolites",
    "version": "2021-10-24",
    "source": "split_index.tsv",
    "built_at": "2026-11-29T15:29:15+08:00",
    "metabolite_count": "2",
}
GOOD_ROWS = [
    ("HMDB0000002", "metabolites/000/HMDB0000002.xml"),
    ("HMDB0000001", "metabolites/000/HMDB0000001.xml"),
]


def _make_sqlite(path: Path, meta: dict[str, str | None], rows: list[tuple[str, str]]) -> Path:
    """按 hmdb.sqlite 的真实结构（meta + metabolite）建一个小样本库。"""
    conn = sqlite3.connect(path)
    try:
        conn.execute("CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT)")
        conn.execute("CREATE TABLE metabolite (accession TEXT PRIMARY KEY, rel_path TEXT NOT NULL)")
        conn.executemany("INSERT INTO meta VALUES (?, ?)", list(meta.items()))
        conn.executemany("INSERT INTO metabolite VALUES (?, ?)", rows)
        conn.commit()
    finally:
        conn.close()
    return path


class TestNormalizeAccession:
    """接口入参 → 库内主 accession（HMDB + 7 位数字）"""

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("HMDB0000001", "HMDB0000001"),
            ("hmdb0304954", "HMDB0304954"),
            ("HMDB00001", "HMDB0000001"),  # HMDB 4.0 之前的 5 位旧号补零
            (" HMDB0000001 ", "HMDB0000001"),
        ],
    )
    def test_valid(self, raw: str, expected: str) -> None:
        assert normalize_accession(raw) == expected

    @pytest.mark.parametrize(
        "raw",
        [
            "",
            "HMDB",
            "HMDB000001",  # 6 位
            "HMDB00000001",  # 8 位
            "HMDB0000001.xml",
            "CHEBI0000001",
            "HMDB0000001\n0",
            "HMDB000000１",  # 全角数字
        ],
    )
    def test_invalid(self, raw: str) -> None:
        assert normalize_accession(raw) is None


class TestPathSafety:
    """version / rel_path 会拼进文件系统路径，任何一段都不能越出根目录"""

    def test_layout_path_ok(self) -> None:
        assert is_safe_rel_path("metabolites/000/HMDB0000001.xml", "HMDB0000001")

    @pytest.mark.parametrize(
        "rel_path",
        [
            "",
            "/etc/passwd",
            "../HMDB0000001.xml",
            "metabolites/../../HMDB0000001.xml",
            "metabolites//HMDB0000001.xml",
            "metabolites/./HMDB0000001.xml",
            "metabolites\\000\\HMDB0000001.xml",
            "metabolites/000/HMDB0000001.xml\n",
            "a" * 256,
        ],
    )
    def test_unsafe_rel_path_rejected(self, rel_path: str) -> None:
        assert not is_safe_rel_path(rel_path)

    def test_filename_must_match_accession(self) -> None:
        assert not is_safe_rel_path("metabolites/000/HMDB0000002.xml", "HMDB0000001")

    @pytest.mark.parametrize("version", ["", ".", "..", "../x", "a/b", ".hidden", "x" * 33, "2021-10-24\n"])
    def test_unsafe_version_rejected(self, version: str) -> None:
        assert not is_safe_version(version)

    def test_build_path(self) -> None:
        path = build_hmdb_xml_path("/app/data/hmdb", "2021-10-24", "metabolites/000/HMDB0000001.xml")
        assert path == Path("/app/data/hmdb/2021-10-24/metabolites/000/HMDB0000001.xml")

    def test_build_path_rejects_traversal(self) -> None:
        with pytest.raises(ValueError):
            build_hmdb_xml_path("/app/data/hmdb", "..", "metabolites/000/HMDB0000001.xml")
        with pytest.raises(ValueError):
            build_hmdb_xml_path("/app/data/hmdb", "2021-10-24", "../../etc/passwd")


class TestImportParsing:
    """导入工具：meta 必填与取值校验、逐行校验、按主键升序产出"""

    def test_good_sqlite(self, tmp_path: Path) -> None:
        conn = open_readonly(_make_sqlite(tmp_path / "hmdb.sqlite", GOOD_META, GOOD_ROWS))
        try:
            release = read_release(conn)
            assert release["version"] == "2021-10-24"
            assert release["dataset"] == "hmdb_metabolites"
            assert release["metabolite_count"] == 2
            assert release["built_at"] == datetime(2026, 11, 29, 7, 29, 15, tzinfo=UTC)
            assert [row["accession"] for row in iter_rows(conn)] == ["HMDB0000001", "HMDB0000002"]
        finally:
            conn.close()

    @pytest.mark.parametrize(
        ("override", "message"),
        [
            ({"dataset": "hmdb_proteins"}, "dataset"),
            ({"version": "../2021-10-24"}, "version"),
            ({"metabolite_count": "two"}, "metabolite_count"),
            ({"metabolite_count": "0"}, "metabolite_count"),
        ],
    )
    def test_bad_meta_rejected(self, tmp_path: Path, override: dict[str, str], message: str) -> None:
        conn = open_readonly(_make_sqlite(tmp_path / "hmdb.sqlite", {**GOOD_META, **override}, GOOD_ROWS))
        try:
            with pytest.raises(ValueError, match=message):
                read_release(conn)
        finally:
            conn.close()

    @pytest.mark.parametrize(
        "meta",
        [
            {key: value for key, value in GOOD_META.items() if key != "version"},  # 缺键
            {**GOOD_META, "version": None},  # 值为 NULL：不能被 str() 成 "None" 冒充合法版本
        ],
    )
    def test_missing_meta_key_rejected(self, tmp_path: Path, meta: dict[str, str | None]) -> None:
        conn = open_readonly(_make_sqlite(tmp_path / "hmdb.sqlite", meta, GOOD_ROWS))
        try:
            with pytest.raises(ValueError, match="version"):
                read_release(conn)
        finally:
            conn.close()

    @pytest.mark.parametrize(
        "row",
        [
            ("HMDB0000003", "../../etc/passwd"),
            ("HMDB0000003", "metabolites/000/HMDB0000004.xml"),
            ("hmdb0000003", "metabolites/000/hmdb0000003.xml"),
        ],
    )
    def test_bad_row_rejected(self, tmp_path: Path, row: tuple[str, str]) -> None:
        conn = open_readonly(_make_sqlite(tmp_path / "hmdb.sqlite", GOOD_META, [*GOOD_ROWS, row]))
        try:
            with pytest.raises(ValueError):
                list(iter_rows(conn))
        finally:
            conn.close()

    def test_count_mismatch_rejected(self, tmp_path: Path) -> None:
        conn = open_readonly(
            _make_sqlite(tmp_path / "hmdb.sqlite", {**GOOD_META, "metabolite_count": "3"}, GOOD_ROWS)
        )
        try:
            with pytest.raises(ValueError, match="行数不符"):
                validate_source(conn)
        finally:
            conn.close()


class TestSyncSelection:
    """--sync：选版本目录的规则 + 版本目录与 XML 的一致性检查"""

    @staticmethod
    def _version_dir(root: Path, name: str, with_sqlite: bool = True) -> Path:
        version_dir = root / name
        version_dir.mkdir(parents=True)
        if with_sqlite:
            _make_sqlite(version_dir / "hmdb.sqlite", {**GOOD_META, "version": name}, GOOD_ROWS)
        return version_dir

    def test_picks_newest_usable_dir(self, tmp_path: Path) -> None:
        self._version_dir(tmp_path, "2021-10-24")
        newest = self._version_dir(tmp_path, "2023-05-01")
        self._version_dir(tmp_path, "2025-01-01", with_sqlite=False)  # 还没拷完（无 hmdb.sqlite）
        self._version_dir(tmp_path, "_2026-01-01")  # _ 前缀 = 停用
        self._version_dir(tmp_path, ".2027-01-01")  # 隐藏目录
        (tmp_path / "2028-01-01").touch()  # 普通文件不是版本目录
        assert find_latest_version_dir(tmp_path) == newest

    def test_no_usable_dir(self, tmp_path: Path) -> None:
        assert find_latest_version_dir(tmp_path / "missing") is None
        assert find_latest_version_dir(tmp_path) is None

    def test_verify_requires_dir_name_equal_version(self, tmp_path: Path) -> None:
        version_dir = tmp_path / "2023-05-01"
        version_dir.mkdir()
        conn = open_readonly(_make_sqlite(version_dir / "hmdb.sqlite", GOOD_META, GOOD_ROWS))  # meta 是 2021-10-24
        try:
            release = validate_source(conn)
            with pytest.raises(ValueError, match="版本目录名"):
                verify_version_dir(conn, version_dir, release)
        finally:
            conn.close()

    def test_verify_reports_missing_xml(self, tmp_path: Path) -> None:
        version_dir = self._version_dir(tmp_path, "2021-10-24")
        xml_dir = version_dir / "metabolites" / "000"
        xml_dir.mkdir(parents=True)
        (xml_dir / "HMDB0000001.xml").write_text("<hmdb/>", encoding="utf-8")  # 只放一个，另一个缺失
        conn = open_readonly(version_dir / "hmdb.sqlite")
        try:
            release = validate_source(conn)
            with pytest.raises(ValueError, match="HMDB0000002"):
                verify_version_dir(conn, version_dir, release)
            (xml_dir / "HMDB0000002.xml").write_text("<hmdb/>", encoding="utf-8")
            verify_version_dir(conn, version_dir, release)  # 补齐后通过
        finally:
            conn.close()
