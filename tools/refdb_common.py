#########################
# Refdb Common - 参考数据库导入框架（HMDB / KEGG 共用）
# 职责: 版本目录发现、sqlite 只读读取与通用校验、表结构指纹、自动建库 + 新表灌数 + 原子切换
# 说明:
#   - 自动建库：导入时 CREATE DATABASE IF NOT EXISTS <refdb.db_name>
#   - 每次导入都按当前模型新建 <表>__new，灌完数据后用一条 RENAME TABLE 把整套表原子换上，再删旧表：
#     表结构永远跟随代码（不写 Alembic 迁移）；切换瞬间完成，接口不会读到半份数据
#   - 表结构指纹（schema_hash）和数据一起写进 release 表：版本没变但代码改了表结构，下次同步也会重建
#   - 中途失败只会留下 __new 表（下次导入先清掉），线上表原样不动
#   - 同一时间只允许一个导入（MariaDB 命名锁 GET_LOCK，随连接关闭释放）：部署中的 migrate 与手动同步撞上时，
#     后来者直接失败、不动库；否则两边会互删对方的 __new 表，甚至把灌了一半的表换上线
#   - database.* 在 import 时会初始化 logger，只能在 initialize_migration_runtime 之后延迟导入
#########################
from __future__ import annotations

import hashlib
import sqlite3
from collections.abc import Awaitable, Callable, Iterable, Iterator, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from sqlalchemy import MetaData, Table, bindparam, insert, select, text
from sqlalchemy.dialects import mysql
from sqlalchemy.ext.asyncio import AsyncConnection
from sqlalchemy.schema import CreateIndex, CreateTable

from models.refdb_base import parse_version_dir_name
from tools.time_tools import utc_time

STAGING_SUFFIX = "__new"
RETIRED_SUFFIX = "__old"
DEFAULT_BATCH_SIZE = 5000
HASH_CHUNK_SIZE = 1024 * 1024
IMPORT_LOCK_NAME_MAX_LENGTH = 64  # MariaDB 命名锁的名字上限


def _noop() -> None:
    return None


@dataclass
class PreparedImport:
    """一份校验通过、待写入的数据（DatasetSpec.prepare 的产物）"""

    release_row: dict[str, Any]  # release 表的一行（按列名），不含 schema_hash / imported_at（框架填）
    expected_rows: dict[str, int]  # 表名 → 应写入行数（release 表除外）
    row_source: Callable[[str], Iterable[dict[str, Any]]]  # 表名 → 源数据行（按列名；每次调用重新读取）
    summary: str
    close: Callable[[], None] = _noop


@dataclass(frozen=True)
class DatasetSpec:
    """一个参考数据集：表定义 + 版本目录约定 + 校验并读取源数据的 prepare"""

    name: str  # 数据集名 = 版本目录前缀（hmdb / kegg）
    marker: str  # 版本目录里的 sqlite 文件名：有它才算一个可导入的版本
    tables: tuple[Table, ...]  # 全部表（含 release 表），按写入顺序
    release_table: Table
    prepare: Callable[[Path, str, bool], PreparedImport]  # (版本目录, 版本号, 是否检查数据文件)；不通过抛 ValueError


def table_of(model: Any) -> Table:
    """SQLModel 表模型 → SQLAlchemy Table"""
    return model.__table__


#########################
# 源数据（sqlite / 文件）
#########################
def open_readonly(path: Path) -> sqlite3.Connection:
    """只读打开 sqlite：mode=ro 不写任何东西；immutable=1 跳过加锁，只读挂载的目录上也能打开"""
    if not path.is_file():
        raise ValueError(f"文件不存在：{path}")
    return sqlite3.connect(f"{path.absolute().as_uri()}?mode=ro&immutable=1", uri=True)


def file_sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(HASH_CHUNK_SIZE):
            digest.update(chunk)
    return digest.hexdigest()


def parse_built_at(value: str | None) -> datetime | None:
    """meta.built_at（ISO 8601）转 UTC，不带时区时按 UTC 处理；缺失或无法解析返回 None（仅展示用，不阻断导入）"""
    if not value or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.strip())
    except ValueError:
        print(f"⚠️  meta.built_at 无法解析，按空值导入：{value!r}")
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def find_latest_version_dir(root: Path, spec: DatasetSpec) -> tuple[Path, str] | None:
    """root 下该数据集版本号最大的目录 (路径, 版本号)；没有返回 None。

    目录名 <数据集>-<版本>，版本是日期，字典序即时间序；只认含 marker（sqlite 文件）的目录。
    拷贝中的新版本先用 _ 开头的临时名，拷完再改名（_ / . 开头的目录天然不参与）。
    """
    if not root.is_dir():
        return None
    candidates: list[tuple[str, Path]] = []
    for entry in root.iterdir():
        version = parse_version_dir_name(entry.name, spec.name)
        if version is not None and entry.is_dir() and (entry / spec.marker).is_file():
            candidates.append((version, entry))
    if not candidates:
        return None
    version, entry = max(candidates)
    return entry, version


def sqlite_columns(conn: sqlite3.Connection, source: str) -> list[str]:
    return [row[1] for row in conn.execute(f'PRAGMA table_info("{source}")')]


def count_rows(conn: sqlite3.Connection, source: str) -> int:
    return int(conn.execute(f'SELECT count(*) FROM "{source}"').fetchone()[0])


def check_columns(conn: sqlite3.Connection, source: str, table: Table) -> None:
    """源表列名（含顺序）必须与目标表一致：导入按列名逐表直拷"""
    actual = sqlite_columns(conn, source)
    expected = [column.name for column in table.columns]
    if actual != expected:
        raise ValueError(f"源表 {source} 的列 {actual} 与目标表 {table.name} 的列 {expected} 不一致")


def check_values_fit(conn: sqlite3.Connection, source: str, table: Table) -> None:
    """非空列不能有 NULL；有长度的字符串列不能超过 MariaDB 列宽（严格模式下超长会在写入中途失败）

    所有列的检查合成一条聚合查询，整表只扫一遍（brite_node 有 27 万行）
    """
    checks: list[tuple[str, str, int | None]] = []  # (聚合表达式, 列名, 列宽；None 表示数 NULL)
    for column in table.columns:
        quoted = f'"{column.name}"'
        if not column.nullable:
            checks.append((f"count(*) - count({quoted})", column.name, None))
        length = getattr(column.type, "length", None)
        if length:
            checks.append((f"coalesce(max(length({quoted})), 0)", column.name, length))
    if not checks:
        return
    values = conn.execute(f'SELECT {", ".join(expr for expr, _, _ in checks)} FROM "{source}"').fetchone()
    for value, (_, name, length) in zip(values, checks, strict=True):
        if length is None and value:
            raise ValueError(f"源表 {source}.{name} 有 {value} 个 NULL，目标列不允许为空")
        if length is not None and value > length:
            raise ValueError(f"源表 {source}.{name} 最长 {value}，超过目标列宽 {length}")


def iter_source_rows(conn: sqlite3.Connection, source: str, table: Table) -> Iterator[dict[str, Any]]:
    """按主键顺序读出源表全部行（键为列名，与目标表一致）：顺序插入对 InnoDB 聚簇索引最友好"""
    names = [column.name for column in table.columns]
    order = [column.name for column in table.primary_key.columns]
    columns_sql = ", ".join(f'"{name}"' for name in names)
    order_sql = ", ".join(f'"{name}"' for name in order)
    for row in conn.execute(f'SELECT {columns_sql} FROM "{source}" ORDER BY {order_sql}'):
        yield dict(zip(names, row, strict=True))


def schema_fingerprint(tables: Sequence[Table]) -> str:
    """表结构指纹：按 MariaDB 方言编译的建表 / 建索引 DDL 求 sha256（代码改了表结构，指纹就变）"""
    dialect = mysql.dialect()
    parts: list[str] = []
    for table in tables:
        parts.append(str(CreateTable(table).compile(dialect=dialect)).strip())
        for index in sorted(table.indexes, key=lambda item: str(item.name)):
            parts.append(str(CreateIndex(index).compile(dialect=dialect)).strip())
    return hashlib.sha256("\n".join(parts).encode("utf-8")).hexdigest()


#########################
# 写库：自动建库 + 新表灌数 + 原子切换
#########################
async def read_release_state(release_table: Table) -> tuple[str, str] | None:
    """库里当前生效的 (版本号, 表结构指纹)；库或表还不存在（从未导入）、或 release 表结构过旧时返回 None（随后整体重建）"""
    from sqlalchemy.exc import DBAPIError  # pylint: disable=import-outside-toplevel

    from database.refdb import is_refdb_missing_error, standalone_refdb_engine  # pylint: disable=import-outside-toplevel

    async with standalone_refdb_engine() as engine:
        try:
            async with engine.connect() as conn:
                row = (
                    await conn.execute(
                        select(release_table.c.version, release_table.c.schema_hash)
                        .order_by(release_table.c.imported_at.desc())
                        .limit(1)
                    )
                ).first()
        except DBAPIError as exc:
            if is_refdb_missing_error(exc):
                return None
            raise
    return (row[0], row[1]) if row is not None else None


async def copy_rows(conn: AsyncConnection, table: Table, rows: Iterable[dict[str, Any]], batch_size: int) -> int:
    """分批写入，每批提交一次（__new 表对外不可见，不需要一个大事务）；返回写入行数"""
    key_by_name = {column.name: column.key for column in table.columns}
    total = 0
    batch: list[dict[str, Any]] = []
    for row in rows:
        batch.append({key_by_name[name]: value for name, value in row.items()})
        if len(batch) >= batch_size:
            await conn.execute(insert(table), batch)
            await conn.commit()
            total += len(batch)
            batch = []
    if batch:
        await conn.execute(insert(table), batch)
        await conn.commit()
        total += len(batch)
    return total


async def _drop_tables(conn: AsyncConnection, names: Sequence[str]) -> None:
    if names:
        await conn.execute(text("DROP TABLE IF EXISTS " + ", ".join(f"`{name}`" for name in names)))


async def _existing_tables(conn: AsyncConnection, names: Sequence[str]) -> set[str]:
    stmt = text(
        "SELECT TABLE_NAME FROM information_schema.TABLES "
        "WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME IN :names"
    ).bindparams(bindparam("names", expanding=True))
    result = await conn.execute(stmt, {"names": list(names)})
    return {str(row[0]) for row in result}


async def _acquire_import_lock(conn: AsyncConnection, database: str) -> None:
    """拿参考库导入锁（不等待）：拿不到说明另一个导入正在进行，直接失败、不动库。锁随连接关闭自动释放"""
    name = f"{database}:refdb_import"[:IMPORT_LOCK_NAME_MAX_LENGTH]
    acquired = (await conn.execute(text("SELECT GET_LOCK(:name, 0)"), {"name": name})).scalar()
    if acquired != 1:
        raise RuntimeError(
            "另一个参考库导入正在进行（部署中的 migrate 或手动同步），本次放弃，参考库保持原样；等它结束后再同步"
        )


async def rebuild_tables(
    tables: Sequence[Table],
    fill: Callable[[AsyncConnection, dict[str, Table]], Awaitable[None]],
) -> None:
    """自动建库 → 拿导入锁 → 按当前模型新建 <表>__new → fill 灌数据 → 一条 RENAME TABLE 原子换上 → 删旧表"""
    from database.refdb import (  # pylint: disable=import-outside-toplevel
        ensure_refdb_database,
        refdb_name,
        standalone_refdb_engine,
    )

    names = [table.name for table in tables]
    await ensure_refdb_database()
    async with standalone_refdb_engine() as engine, engine.connect() as conn:
        # 整个过程用同一条连接，锁一直持有到退出
        await _acquire_import_lock(conn, refdb_name())
        # 上次中断留下的 __new / __old 先清掉
        await _drop_tables(conn, [name + suffix for name in names for suffix in (STAGING_SUFFIX, RETIRED_SUFFIX)])
        staging_metadata = MetaData()
        staging = {table.name: table.to_metadata(staging_metadata, name=table.name + STAGING_SUFFIX) for table in tables}
        await conn.run_sync(staging_metadata.create_all)
        await conn.commit()

        await fill(conn, staging)

        # 一条 RENAME TABLE 内的多组改名是原子的：接口要么看到整套旧表，要么看到整套新表
        live = await _existing_tables(conn, names)
        renames: list[str] = []
        for name in names:
            if name in live:
                renames.append(f"`{name}` TO `{name}{RETIRED_SUFFIX}`")
            renames.append(f"`{name}{STAGING_SUFFIX}` TO `{name}`")
        await conn.execute(text("RENAME TABLE " + ", ".join(renames)))
        await _drop_tables(conn, [name + RETIRED_SUFFIX for name in names if name in live])
        await conn.commit()


async def import_prepared(spec: DatasetSpec, prepared: PreparedImport, batch_size: int) -> dict[str, int]:
    """把校验通过的数据写进参考库（自动建库建表 + 原子切换）；返回各表写入行数"""
    written: dict[str, int] = {}
    release_row = {
        **prepared.release_row,
        "schema_hash": schema_fingerprint(spec.tables),
        "imported_at": utc_time(),
    }

    async def fill(conn: AsyncConnection, staging: dict[str, Table]) -> None:
        for table in spec.tables:
            if table is spec.release_table:
                continue
            count = await copy_rows(conn, staging[table.name], prepared.row_source(table.name), batch_size)
            expected = prepared.expected_rows[table.name]
            if count != expected:
                raise RuntimeError(f"{table.name} 写入 {count} 行，与预期 {expected} 行不符，已放弃本次导入（线上表未动）")
            written[table.name] = count
            print(f"  {table.name}: {count} 行", flush=True)
        await copy_rows(conn, staging[spec.release_table.name], [release_row], 1)

    await rebuild_tables(spec.tables, fill)
    return written
