#########################
# Refdb Sync - 参考数据库（HMDB / KEGG）同步与手动导入入口
# 用法:
#   部署时（compose 的 migrate 服务在 alembic 升级之后自动执行）：
#     python -m tools.refdb_sync                   # 各数据集取 data_root 下最新的 <数据集>-<版本>/，需要时自动建库建表并导入
#   服务器上手动（app / migrate 容器里）：
#     python -m tools.refdb_sync --dry-run         # 只看会做什么（读库状态 + 完整校验，不写库）
#     python -m tools.refdb_sync --dataset kegg    # 只同步 KEGG
#     python -m tools.refdb_sync --dataset kegg --dir /app/data/refdb/kegg-2026-11-18 --yes   # 强制导入指定目录
#   本地校验数据（不连库、不需要配置）：
#     python -m tools.refdb_sync --dataset kegg --dir dbexample/kegg-2026-11-18 --dry-run --skip-file-check
# 规则:
#   - 库里的版本号与表结构指纹都和目标一致就跳过；首次导入、换版本、代码改了表结构都会自动重建
#   - 自动同步总是检查数据文件（HMDB 的 XML 是否齐全、KEGG 通路图的大小与 sha256）
#   - 新版本先拷到以 _ 开头的临时目录，拷完、校验后再改名去掉 _；_ 或 . 开头的目录不参与同步
#   - 同一时间只允许一个导入（MariaDB 命名锁）：与正在进行的导入撞上时直接失败、参考库保持原样
#   - 一个数据集失败不影响另一个；有失败时退出码为 1（部署时由 compose 命令兜底，不阻塞部署）
#########################
from __future__ import annotations

import argparse
import asyncio
import sys
import traceback
from pathlib import Path

from database.migration_config import initialize_migration_runtime
from models.refdb_base import parse_version_dir_name
from tools.hmdb_import import HMDB_SPEC
from tools.kegg_import import KEGG_SPEC
from tools.refdb_common import (
    DEFAULT_BATCH_SIZE,
    DatasetSpec,
    find_latest_version_dir,
    import_prepared,
    read_release_state,
    schema_fingerprint,
)

DATASETS: dict[str, DatasetSpec] = {spec.name: spec for spec in (HMDB_SPEC, KEGG_SPEC)}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="参考数据库（HMDB / KEGG）同步与导入：自动建库建表，原子切换")
    parser.add_argument("--dataset", choices=sorted(DATASETS), help="只处理这一个数据集（默认全部）")
    parser.add_argument("--dir", type=Path, help="手动导入指定的版本目录（须同时给 --dataset；目录名为 <数据集>-<版本>）")
    parser.add_argument("--yes", action="store_true", help="手动导入且库里已有数据时确认覆盖")
    parser.add_argument("--skip-file-check", action="store_true", help="手动导入时跳过数据文件检查（只校验 sqlite）")
    parser.add_argument("--dry-run", action="store_true", help="只校验并打印将要执行的操作，不写数据库")
    parser.add_argument("--batch-size", type=int, default=DEFAULT_BATCH_SIZE, help=f"每批插入行数（默认 {DEFAULT_BATCH_SIZE}）")
    return parser


async def import_dir(
    spec: DatasetSpec,
    version_dir: Path,
    version: str,
    *,
    check_files: bool,
    dry_run: bool,
    batch_size: int,
) -> None:
    """校验一个版本目录并导入（dry_run 只校验）；校验不过抛 ValueError"""
    prepared = spec.prepare(version_dir, version, check_files)
    try:
        print(f"[{spec.name}] 校验通过：{prepared.summary}", flush=True)
        if dry_run:
            print(f"[{spec.name}] --dry-run：未写数据库")
            return
        written = await import_prepared(spec, prepared, batch_size)
        print(f"✅ [{spec.name}] 导入完成：版本 {version}，共 {sum(written.values())} 行，已原子切换")
    finally:
        prepared.close()


async def sync_dataset(spec: DatasetSpec, root: Path, *, dry_run: bool, batch_size: int) -> None:
    """取 root 下该数据集最新的版本目录；库里版本号与表结构指纹都一致就跳过，否则导入"""
    found = find_latest_version_dir(root, spec)
    if found is None:
        print(f"ℹ️  [{spec.name}] {root} 下没有可导入的版本目录（{spec.name}-<版本>/{spec.marker}），跳过")
        return
    version_dir, version = found

    state = await read_release_state(spec.release_table)
    target = (version, schema_fingerprint(spec.tables))
    if state == target:
        print(f"✅ [{spec.name}] 已是最新：版本 {version}，表结构未变，跳过")
        return

    if state is None:
        reason = "首次导入或旧表不兼容（自动建库建表）"
    elif state[0] != version:
        reason = f"版本变化 {state[0]} → {version}"
    else:
        reason = "表结构变化，按当前代码重建"
    print(f"[{spec.name}] {reason}：{version_dir}", flush=True)
    await import_dir(spec, version_dir, version, check_files=True, dry_run=dry_run, batch_size=batch_size)


async def run_sync(specs: list[DatasetSpec], dry_run: bool, batch_size: int) -> int:
    initialize_migration_runtime()
    from database.refdb import refdb_data_root  # pylint: disable=import-outside-toplevel

    root = refdb_data_root()
    if root is None:
        print("ℹ️  refdb.data_root 未配置，跳过参考库同步")
        return 0

    failed: list[str] = []
    for spec in specs:
        try:
            await sync_dataset(spec, root, dry_run=dry_run, batch_size=batch_size)
        except ValueError as exc:
            print(f"❌ [{spec.name}] 校验失败，参考库保持原样：{exc}")
            failed.append(spec.name)
        except Exception as exc:  # noqa: BLE001  # pylint: disable=broad-exception-caught
            # 各数据集互相隔离：一个失败（含数据库错误）不影响另一个，最后统一以退出码反映
            print(f"❌ [{spec.name}] 同步失败，参考库保持原样：{exc!r}")
            traceback.print_exc()
            failed.append(spec.name)
    return 1 if failed else 0


async def run_manual(spec: DatasetSpec, version_dir: Path, args: argparse.Namespace) -> int:
    version = parse_version_dir_name(version_dir.name, spec.name)
    if version is None or not version_dir.is_dir():
        print(f"❌ {version_dir} 不是 {spec.name} 的版本目录（目录名应为 {spec.name}-<版本>）")
        return 1

    if not args.dry_run:
        initialize_migration_runtime()
        state = await read_release_state(spec.release_table)
        if state is not None and not args.yes:
            print(f"❌ 参考库里已有 {spec.name} 版本 {state[0]}；确认覆盖请加 --yes")
            return 1

    try:
        await import_dir(
            spec,
            version_dir,
            version,
            check_files=not args.skip_file_check,
            dry_run=args.dry_run,
            batch_size=max(1, args.batch_size),
        )
    except ValueError as exc:
        print(f"❌ [{spec.name}] 校验失败：{exc}")
        return 1
    return 0


async def main() -> int:
    parser = build_parser()
    args = parser.parse_args()
    if args.dir is not None:
        if args.dataset is None:
            parser.error("--dir 需要同时指定 --dataset")
        return await run_manual(DATASETS[args.dataset], args.dir, args)
    specs = [DATASETS[args.dataset]] if args.dataset else list(DATASETS.values())
    return await run_sync(specs, args.dry_run, max(1, args.batch_size))


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
