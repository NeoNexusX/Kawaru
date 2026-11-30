"""HMDB 代谢物索引单元测试（无需 DB / Redis / 真实 XML，纯本地逻辑）

覆盖：accession 规范化、XML 路径拼接与防穿越、导入时对 hmdb.sqlite 的解析校验、版本目录的选择规则。

运行：
    uv run pytest tests/test_hmdb_unit.py -v
"""
from __future__ import annotations

import sqlite3
from datetime import UTC, datetime
from pathlib import Path

import pytest

from api_services.refdb_file_service import build_data_file_path
from models.hmdb_models import normalize_accession
from tools.hmdb_import import (
    HMDB_SPEC,
    iter_rows,
    prepare,
    read_release,
    validate_source,
)
from tools.refdb_common import find_latest_version_dir, open_readonly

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
    """按 hmdb.sqlite 的真实结构（meta + metabolite）建一个小样本库"""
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


def _make_version_dir(root: Path, name: str, *, with_sqlite: bool = True, version: str | None = None) -> Path:
    version_dir = root / name
    version_dir.mkdir(parents=True)
    if with_sqlite:
        meta = {**GOOD_META, "version": version or name.removeprefix("hmdb-")}
        _make_sqlite(version_dir / "hmdb.sqlite", meta, GOOD_ROWS)
    return version_dir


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
        ["", "HMDB", "HMDB000001", "HMDB00000001", "HMDB0000001.xml", "CHEBI0000001", "HMDB0000001\n0", "HMDB000000１"],
    )
    def test_invalid(self, raw: str) -> None:
        assert normalize_accession(raw) is None


class TestXmlPath:
    """{data_root}/hmdb-{version}/{rel_path}，任何一段都不能越出根目录"""

    def test_build_path(self) -> None:
        path = build_data_file_path(
            Path("/app/data/refdb"), "hmdb", "2021-10-24", "metabolites/000/HMDB0000001.xml", "HMDB0000001.xml"
        )
        assert path == Path("/app/data/refdb/hmdb-2021-10-24/metabolites/000/HMDB0000001.xml")

    @pytest.mark.parametrize(
        ("version", "rel_path"),
        [
            ("..", "metabolites/000/HMDB0000001.xml"),
            ("2021-10-24", "../../etc/passwd"),
            ("2021-10-24", "/etc/passwd"),
            ("2021-10-24", "metabolites/000/HMDB0000002.xml"),  # 索引错位：文件名不是 {accession}.xml
        ],
    )
    def test_rejects_traversal(self, version: str, rel_path: str) -> None:
        with pytest.raises(ValueError):
            build_data_file_path(Path("/app/data/refdb"), "hmdb", version, rel_path, "HMDB0000001.xml")


class TestImportParsing:
    """导入：meta 必填与取值校验、逐行校验、按主键升序产出"""

    def test_good_sqlite(self, tmp_path: Path) -> None:
        conn = open_readonly(_make_sqlite(tmp_path / "hmdb.sqlite", GOOD_META, GOOD_ROWS))
        try:
            release = validate_source(conn)
            assert release["version"] == "2021-10-24"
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
            ({"version": None}, "version"),  # NULL 不能被 str() 成 "None" 冒充合法版本
            ({"metabolite_count": "two"}, "metabolite_count"),
            ({"metabolite_count": "0"}, "metabolite_count"),
        ],
    )
    def test_bad_meta_rejected(self, tmp_path: Path, override: dict[str, str | None], message: str) -> None:
        conn = open_readonly(_make_sqlite(tmp_path / "hmdb.sqlite", {**GOOD_META, **override}, GOOD_ROWS))
        try:
            with pytest.raises(ValueError, match=message):
                read_release(conn)
        finally:
            conn.close()

    @pytest.mark.parametrize(
        "row",
        [
            ("HMDB0000003", "../../etc/passwd"),
            ("HMDB0000003", "metabolites/000/HMDB0000004.xml"),  # 文件名与 accession 不符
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
        conn = open_readonly(_make_sqlite(tmp_path / "hmdb.sqlite", {**GOOD_META, "metabolite_count": "3"}, GOOD_ROWS))
        try:
            with pytest.raises(ValueError, match="行数不符"):
                validate_source(conn)
        finally:
            conn.close()


class TestPrepare:
    """prepare：目录版本须等于 meta.version；检查文件时 XML 必须齐全"""

    def test_version_must_match_dir(self, tmp_path: Path) -> None:
        version_dir = _make_version_dir(tmp_path, "hmdb-2023-05-01", version="2021-10-24")
        with pytest.raises(ValueError, match="不一致"):
            prepare(version_dir, "2023-05-01", check_files=False)

    def test_missing_xml_reported(self, tmp_path: Path) -> None:
        version_dir = _make_version_dir(tmp_path, "hmdb-2021-10-24")
        xml_dir = version_dir / "metabolites" / "000"
        xml_dir.mkdir(parents=True)
        (xml_dir / "HMDB0000001.xml").write_text("<hmdb/>", encoding="utf-8")  # 只放一个，另一个缺失
        with pytest.raises(ValueError, match="HMDB0000002"):
            prepare(version_dir, "2021-10-24", check_files=True)

        (xml_dir / "HMDB0000002.xml").write_text("<hmdb/>", encoding="utf-8")  # 补齐后通过
        prepared = prepare(version_dir, "2021-10-24", check_files=True)
        try:
            assert prepared.expected_rows == {"hmdb_metabolite": 2}
            assert [row["accession"] for row in prepared.row_source("hmdb_metabolite")] == ["HMDB0000001", "HMDB0000002"]
        finally:
            prepared.close()


class TestVersionDirSelection:
    """同步时选版本目录：<数据集>-<版本>、含 sqlite、不以 _ / . 开头，取版本最大的"""

    def test_picks_newest_usable_dir(self, tmp_path: Path) -> None:
        _make_version_dir(tmp_path, "hmdb-2021-10-24")
        newest = _make_version_dir(tmp_path, "hmdb-2023-05-01")
        _make_version_dir(tmp_path, "hmdb-2025-01-01", with_sqlite=False)  # 还没拷完（无 hmdb.sqlite）
        _make_version_dir(tmp_path, "_hmdb-2026-01-01")  # _ 前缀 = 拷贝中 / 停用
        _make_version_dir(tmp_path, "kegg-2027-01-01")  # 别的数据集
        (tmp_path / "hmdb-2028-01-01").touch()  # 普通文件不是版本目录
        assert find_latest_version_dir(tmp_path, HMDB_SPEC) == (newest, "2023-05-01")

    def test_no_usable_dir(self, tmp_path: Path) -> None:
        assert find_latest_version_dir(tmp_path / "missing", HMDB_SPEC) is None
        assert find_latest_version_dir(tmp_path, HMDB_SPEC) is None
