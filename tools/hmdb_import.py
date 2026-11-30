#########################
# HMDB 索引导入工具
# 职责: 把离线构建的 hmdb.sqlite（meta + metabolite）写入 hmdb_release / hmdb_metabolite（单事务全量替换）
# 说明:
#   - 只读打开 sqlite（mode=ro&immutable=1，不改源文件，只读挂载上也能开），只写数据库；XML 不入库
#   - 导入即"全量替换"：同一份数据重复导入结果一致（天然幂等）。版本号与索引在同一事务里切换，
#     InnoDB MVCC 保证接口要么读到旧版本、要么读到新版本，不会读到半份
#   - 数据布局：<hmdb_xml_root>/<版本>/{hmdb.sqlite, metabolites/...}，rel_path 相对版本目录，
#     版本目录名必须等于 meta.version（接口按 <根目录>/<version>/<rel_path> 找文件）
# 两种模式:
#   --sync    部署时自动执行（compose 的 migrate 服务在 alembic 升级之后调用）：
#             取根目录下名字最大的版本目录（目录名是日期，字典序即时间序）；库里已是该版本则直接跳过，
#             否则完整校验（含 XML 逐个存在性检查）后导入。部署时失败不阻塞部署（compose 命令兜底）
#   --sqlite  手动导入指定文件（排障 / 临时回退），库里已有数据时需加 --yes
# 用法（服务器上的 app / migrate 容器里，宿主机 data/hmdb 已只读挂载到 /app/data/hmdb）:
#   python -m tools.hmdb_import --sync --dry-run      # 看同步会做什么（只读）
#   python -m tools.hmdb_import --sync                # 立即同步（等同部署时那一步）
#   python -m tools.hmdb_import --sqlite /app/data/hmdb/2021-10-24/hmdb.sqlite --check-files --yes
# 换版本 / 停用版本:
#   - 新版本先拷到以 _ 开头的临时目录（如 _2025-06-01），拷完、校验无误后再改名去掉 _（改名是原子的），
#     避免部署时选中拷了一半的目录；以 _ 或 . 开头的目录一律不参与 --sync
#   - 手动导入旧版本只是临时回退：下次部署 --sync 会切回最新目录；要长期回退，把新版本目录改名加 _ 前缀
#########################
from __future__ import annotations

import argparse
import asyncio
import hashlib
import sqlite3
import sys
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from sqlalchemy import delete, func, insert, select
from sqlmodel import col

from boot.config import get_config
from database.migration_config import initialize_migration_runtime
from models.hmdb_models import (
    ACCESSION_RE,
    HmdbMetaboliteInDB,
    HmdbReleaseInDB,
    is_safe_rel_path,
    is_safe_version,
)
from tools.time_tools import utc_time

SQLITE_NAME = "hmdb.sqlite"
EXPECTED_DATASET = "hmdb_metabolites"
REQUIRED_META_KEYS = ("dataset", "version", "metabolite_count")
DEFAULT_BATCH_SIZE = 5000
PROGRESS_EVERY = 50000
HASH_CHUNK_SIZE = 1024 * 1024
MISSING_EXAMPLES = 10


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="把 hmdb.sqlite 导入 hmdb_release / hmdb_metabolite（单事务全量替换）"
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument(
        "--sync",
        action="store_true",
        help="同步模式：导入 storage.hmdb_xml_root 下最新的版本目录；库里已是该版本则跳过（部署时自动执行）",
    )
    mode.add_argument(
        "--sqlite",
        type=Path,
        help="手动模式：导入指定的 hmdb.sqlite（应位于版本目录内，如 /app/data/hmdb/2021-10-24/hmdb.sqlite）",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=DEFAULT_BATCH_SIZE,
        help=f"每批插入行数（默认 {DEFAULT_BATCH_SIZE}）",
    )
    parser.add_argument(
        "--check-files",
        action="store_true",
        help="手动模式下逐个确认 XML 存在（同步模式总是检查）",
    )
    parser.add_argument("--dry-run", action="store_true", help="只校验并打印将要执行的操作，不写数据库")
    parser.add_argument("--yes", action="store_true", help="手动模式下库里已有数据时确认全量覆盖（防手滑）")
    return parser


def file_sha256(path: Path) -> str:
    """sqlite 文件的 SHA256，可与同目录 CHECKSUMS.sha256 中 hmdb.sqlite 那一行人工核对。"""
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(HASH_CHUNK_SIZE):
            digest.update(chunk)
    return digest.hexdigest()


def open_readonly(path: Path) -> sqlite3.Connection:
    """只读打开 sqlite：mode=ro 不写任何东西；immutable=1 跳过加锁，只读挂载的目录上也能打开。"""
    return sqlite3.connect(f"{path.absolute().as_uri()}?mode=ro&immutable=1", uri=True)


def find_latest_version_dir(root: Path) -> Path | None:
    """根目录下名字最大的版本目录；没有可用目录返回 None。

    只认名字合法（is_safe_version：字母数字开头，所以 _ / . 开头的目录天然被排除）
    且含 hmdb.sqlite 的子目录。目录名是日期，字典序即时间序。
    """
    if not root.is_dir():
        return None
    candidates = [
        entry
        for entry in root.iterdir()
        if entry.is_dir() and is_safe_version(entry.name) and (entry / SQLITE_NAME).is_file()
    ]
    return max(candidates, key=lambda entry: entry.name, default=None)


def parse_built_at(value: str | None) -> datetime | None:
    """meta.built_at（ISO 8601）转 UTC，不带时区时按 UTC 处理；缺失或无法解析返回 None（仅展示用，不阻断导入）。"""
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


def read_release(conn: sqlite3.Connection) -> dict[str, Any]:
    """读取并校验 meta 表，产出 hmdb_release 的一行（imported_at 写库时再填）。

    校验失败抛 ValueError。
    """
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
    """逐行读取并校验 metabolite 表，产出可直接 insert 的 dict。

    按 accession 升序读取 = InnoDB 主键顺序，顺序插入最快。校验失败抛 ValueError（带行号）。
    """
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
        if not isinstance(rel_path, str) or not is_safe_rel_path(rel_path, accession):
            raise ValueError(
                f"第 {row_no} 行：rel_path 非法 {rel_path!r}"
                f"（须为相对路径、不含 . / ..、字符限字母数字 . _ - /、文件名为 {accession}.xml）"
            )
        yield {"accession": accession, "rel_path": rel_path}


def validate_source(conn: sqlite3.Connection) -> dict[str, Any]:
    """完整校验 sqlite（meta + 全部行 + 行数一致），通过后返回 hmdb_release 的一行；不通过抛 ValueError。"""
    release = read_release(conn)
    count = sum(1 for _ in iter_rows(conn))
    if count != release["metabolite_count"]:
        raise ValueError(
            f"行数不符：meta.metabolite_count={release['metabolite_count']}，metabolite 表实际 {count} 行"
        )
    print(f"校验通过：dataset={release['dataset']} version={release['version']}，共 {count} 条")
    return release


def find_missing_files(conn: sqlite3.Connection, version_dir: Path) -> tuple[int, list[str]]:
    """逐个 stat：返回 (缺失个数, 前 MISSING_EXAMPLES 个缺失的 rel_path)。"""
    missing = 0
    examples: list[str] = []
    for row in iter_rows(conn):
        if not (version_dir / row["rel_path"]).is_file():
            missing += 1
            if len(examples) < MISSING_EXAMPLES:
                examples.append(row["rel_path"])
    return missing, examples


def verify_version_dir(conn: sqlite3.Connection, version_dir: Path, release: dict[str, Any]) -> None:
    """版本目录名须等于 meta.version，且每个 rel_path 指向的 XML 都在；不满足抛 ValueError。"""
    if version_dir.name != release["version"]:
        raise ValueError(
            f"版本目录名 {version_dir.name!r} ≠ meta.version {release['version']!r}"
            "（接口按 <根目录>/<version>/<rel_path> 找文件）"
        )
    print(f"检查 XML 文件：{version_dir}/<rel_path> ...", flush=True)
    missing, examples = find_missing_files(conn, version_dir)
    if missing:
        raise ValueError(f"缺少 {missing} 个 XML 文件，例如：{', '.join(examples)}")
    print(f"XML 文件齐全：{release['metabolite_count']} 个")


async def read_current_state() -> tuple[str | None, int]:
    """库里当前的 (版本号, 索引行数)；未导入过为 (None, 0)。"""
    from database.db import get_standalone_async_session  # pylint: disable=import-outside-toplevel

    async with get_standalone_async_session() as session:
        version = await session.scalar(
            select(HmdbReleaseInDB.version)
            .order_by(col(HmdbReleaseInDB.imported_at).desc())  # pylint: disable=no-member
            .limit(1)
        )
        count = await session.scalar(select(func.count()).select_from(HmdbMetaboliteInDB))  # pylint: disable=not-callable
        return version, int(count or 0)


async def replace_all(conn: sqlite3.Connection, release: dict[str, Any], batch_size: int) -> int:
    """单事务清空重写两张表；返回写入的索引行数（任何异常自动回滚，旧数据不受影响）。"""
    from database.db import get_standalone_async_session  # pylint: disable=import-outside-toplevel

    inserted = 0
    # 用 exec 而非 execute：sqlmodel 把 execute 标成 deprecated（运行时告警），exec 同样支持 insert/delete
    # 与 params 批量参数（executemany）
    async with get_standalone_async_session() as session, session.begin():
        await session.exec(delete(HmdbMetaboliteInDB))
        await session.exec(delete(HmdbReleaseInDB))
        await session.exec(insert(HmdbReleaseInDB), params=[{**release, "imported_at": utc_time()}])

        batch: list[dict[str, str]] = []
        for row in iter_rows(conn):
            batch.append(row)
            if len(batch) >= batch_size:
                await session.exec(insert(HmdbMetaboliteInDB), params=batch)
                inserted += len(batch)
                batch = []
                if inserted % PROGRESS_EVERY < batch_size:
                    print(f"  已写入 {inserted} 行...", flush=True)
        if batch:
            await session.exec(insert(HmdbMetaboliteInDB), params=batch)
            inserted += len(batch)

        # 提交前最后一道闸：行数与 meta 不符就整体回滚，绝不留下半套索引
        if inserted != release["metabolite_count"]:
            raise RuntimeError(
                f"写入行数 {inserted} 与 meta.metabolite_count {release['metabolite_count']} 不符，已回滚"
            )
    return inserted


async def run_sync(dry_run: bool, batch_size: int) -> int:
    """同步模式：把根目录下最新版本导入库；库里已是该版本则跳过。

    返回码如实反映结果（0 = 已同步或无事可做，1 = 失败）；"部署时失败不阻塞部署"
    由 compose 的 migrate 命令兜底（... --sync || echo ...），这里不吞错误。
    """
    # database.db 在 import 时会调用 get_logger，只能在 init_logging 之后延迟导入
    initialize_migration_runtime()

    root_value = (get_config().storage.hmdb_xml_root or "").strip()
    if not root_value:
        print("ℹ️  HMDB 同步跳过：storage.hmdb_xml_root 未配置")
        return 0

    version_dir = find_latest_version_dir(Path(root_value))
    if version_dir is None:
        print(f"ℹ️  HMDB 同步跳过：{root_value} 下没有可导入的版本目录（<版本>/{SQLITE_NAME}）")
        return 0

    current_version, existing = await read_current_state()
    if current_version == version_dir.name and existing > 0:
        print(f"✅ HMDB 已是最新版本 {current_version}（{existing} 条），无需同步")
        return 0

    print(f"HMDB 同步：库内版本 {current_version or '无'} → 磁盘最新版本 {version_dir.name}")
    conn = open_readonly(version_dir / SQLITE_NAME)
    try:
        try:
            release = validate_source(conn)
            verify_version_dir(conn, version_dir, release)
        except ValueError as exc:
            print(f"❌ HMDB 同步失败（库内数据保持不变）：{exc}")
            return 1

        if dry_run:
            print(f"--dry-run：将把库内版本替换为 {release['version']}，未写数据库")
            return 0

        inserted = await replace_all(conn, release, batch_size)
    finally:
        conn.close()

    print(f"✅ HMDB 同步完成：version={release['version']}，{inserted} 条，单事务提交")
    return 0


async def run_manual(args: argparse.Namespace) -> int:
    """手动模式：导入指定的 hmdb.sqlite（库里已有数据时须加 --yes）。"""
    path: Path = args.sqlite
    if not path.is_file():
        print(f"❌ 文件不存在：{path}")
        return 1

    print(f"文件：{path}")
    print(f"大小：{path.stat().st_size} 字节")
    print(f"SHA256：{file_sha256(path)}（可与同目录 CHECKSUMS.sha256 核对）")

    conn = open_readonly(path)
    try:
        try:
            release = validate_source(conn)
            if args.check_files:
                verify_version_dir(conn, path.absolute().parent, release)
        except ValueError as exc:
            print(f"❌ 校验失败：{exc}")
            return 1

        if args.dry_run:
            print("--dry-run：未写数据库")
            return 0

        # database.db 在 import 时会调用 get_logger，只能在 init_logging 之后延迟导入
        initialize_migration_runtime()

        current_version, existing = await read_current_state()
        if (current_version or existing) and not args.yes:
            print(f"❌ 库里已有版本 {current_version}（{existing} 条）；确认全量覆盖请加 --yes")
            return 1

        print(
            f"开始导入（现有版本 {current_version or '无'}，{existing} 条；"
            f"将整体替换为 {release['version']}）..."
        )
        inserted = await replace_all(conn, release, max(1, args.batch_size))
        print(f"✅ 导入完成：version={release['version']}，{inserted} 条，单事务提交")
        return 0
    finally:
        conn.close()


async def main() -> int:
    args = build_parser().parse_args()
    if args.sync:
        return await run_sync(dry_run=args.dry_run, batch_size=max(1, args.batch_size))
    return await run_manual(args)


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
