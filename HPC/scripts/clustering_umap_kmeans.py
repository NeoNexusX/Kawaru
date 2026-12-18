# -*- coding: utf-8 -*-
"""
HPC UMAP/KMeans 聚类作业（E-HPC INSTANT 容器）。

main：容器命令行入口，输入 --run-id / --source-zarr-path：列举源 zarr、并发下载
（默认跳过 ion_image/intensity 数据块，元数据仍下载）、丢弃下载文件的 page cache
（cgroup 配额按 进程+缓存 总量计费，见 _drop_file_cache）、UMAP 结果写回源 zarr、
快照差异增量回传；终态写 manifest.json 到 OSS（peak_rss 之外附进程 RSS 构成的
采样高水位与主缺页数），配置了回调环境变量时同时回调主服务 clustering_callback
端点。
warm_up（--warm-up）：镜像构建期入口，用合成数据集真实跑一遍 UMAP，把 numba 编译
缓存和 matplotlib 字体缓存预写进镜像层。

下载与上传均固定使用 8 个 worker；下载以 64 个对象为一批，单个对象经条件 GET
（If-Match）、大小及 ETag 校验后原子替换目标文件，不产生半截文件；系统盘剩余空间
不足时直接报 ENOSPC。

退出码：0 成功 / 2 UMAP 流水线失败 / 3 manifest 上传失败 / 124 外层 IO 超时 / 64 配置或凭证错误。

环境变量：
    OSS_BUCKET_NAME / OSS_ENDPOINT_URL            OSS bucket / endpoint（必填）
    ALIBABA_CLOUD_ACCESS_KEY_ID / ALIBABA_CLOUD_ACCESS_KEY_SECRET /
    ALIBABA_CLOUD_SECURITY_TOKEN                  提交方经作业环境变量传入的 STS 临时凭证（必填）；
                                                  INSTANT 单个环境变量值上限 256 字符，token 可
                                                  分块为 OSS_TOKEN_0..n 传入，本变量未设时按序号拼回
    CLUSTERING_FC_CALLBACK_URL / CALLBACK_TOKEN   可选回调；不设则只写 manifest
    OSS_RESULTS_PREFIX                            manifest 归档前缀，默认 hpc-clustering
    WORK_ROOT                                     工作目录父目录，默认 /tmp（系统盘）
    OSS_DOWNLOAD_EXCLUDE_ARRAYS                   默认 ion_image/intensity；空串为完整下载
    UMAP_VERBOSE                                  UMAP 诊断日志默认开启，设为 0 关闭
    UMAP_FULL_MATRIX_MB                           可选固定矩阵预算（MiB）：正值直接生效；
                                                  未设或非正值时按作业内存自动反推
    MEMORY_LIMIT_MB                               可选：显式指定可用内存（MiB）；默认读
                                                  cgroup 限制，取不到按 2048
"""

# Supervision must start before importing calculation dependencies.
if __name__ == "__main__":
    from hpc_runtime import bootstrap
    bootstrap(__file__)

import argparse
import logging
import math
import os
import resource
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import chdir
from fractions import Fraction
from importlib.metadata import version
from inspect import signature
from itertools import islice
from pathlib import Path

import hpc_runtime as runtime
from hpc_io import download_object, local_files, missing_oss_environment
from hpc_io import objects as oss_objects
from hpc_io import prepare_work_directory, report_result, upload_files, valid_path

logger = logging.getLogger()

# UMAP 三阶段峰值内存模型（单位 MiB），覆盖 NN Descent、Anchor PCA 与抽样 Transform，
# 另留 5% 运行余量。全量预测峰值 Peak_full = max(P_NN, P_anc_full) 供选机和作业共用。
UMAP_BASE_MIB = Fraction(1400)
# 抽样预览与超宽矩阵的实测峰值仍可高于分阶段估计，单独预留，不影响全量选机。
UMAP_SAMPLED_RESERVE_MIB = Fraction(512)
UMAP_MEMORY_SAFETY = Fraction("0.95")
UMAP_NN_MATRIX_MULTIPLIER = Fraction("2.05")
UMAP_SQ8_MIN_FEATURES = 512
UMAP_SQ8_MAX_FEATURES = 65793
UMAP_SQ8_CODES_MULTIPLIER = Fraction("0.50")
UMAP_SQ8_CLIP_SAMPLE_ROWS = 50000
UMAP_FIT_ROW_KIB = Fraction(2)
UMAP_TOTAL_ROW_KIB = Fraction(1)
UMAP_ANCHOR_SAMPLE_SIZE = 4096
UMAP_ANCHOR_LIVE_FULL = Fraction("1.05")
UMAP_ANCHOR_LIVE_SAMPLED = Fraction("2.05")
UMAP_ANCHOR_COPY_MULTIPLIER = Fraction("5.25")
UMAP_ANCHOR_ALIAS_MULTIPLIER = Fraction("4.25")
UMAP_TRANSFORM_MATRIX_MULTIPLIER = Fraction("3.25")
UMAP_TRANSFORM_QUERY_MULTIPLIER = Fraction("2.25")
UMAP_TRANSFORM_BATCH_BUDGET_MIB = 64
UMAP_TRANSFORM_BATCH_MIN = 64
UMAP_TRANSFORM_BATCH_MAX = 1024
# 下载时跳过数据 chunk 的数组（zarr 根内相对路径）。
# ion_image/intensity 是与 spectra/intensity 相同数据的 ion-major 副本：UMAP 流程只读
# spectra 视图与 axes/mz、axes/coordinates，但 reader 打开时的布局校验要求 ion_image
# 元数据完整并读 ion_image/offsets 首尾值，因此只跳过该数组的 chunk，元数据始终下载。
# 置空环境变量可恢复完整复制。
OSS_DOWNLOAD_EXCLUDE_ARRAYS = frozenset(
    p.strip().strip("/")
    for p in os.environ.get("OSS_DOWNLOAD_EXCLUDE_ARRAYS", "ion_image/intensity").split(",")
    if p.strip()
)
_UNUSED_ARRAYS = frozenset({"ion_image/intensity"})
_ZARR_METADATA_FILES = frozenset({"zarr.json", ".zarray", ".zattrs", ".zgroup", ".zmetadata"})
# 下载与回传都固定使用 8 个 worker，分批提交避免一次性排队过多任务。
OSS_DOWNLOAD_MAX_WORKERS = 8
OSS_DOWNLOAD_SUBMIT_BATCH = 64
OSS_UPLOAD_MAX_WORKERS = 8



def main() -> int:
    """容器命令行入口；返回进程退出码（见模块 docstring）。"""

    # --- 命令行参数解析与日志配置 ---------------------------------------------

    parser = argparse.ArgumentParser(description="HPC UMAP/KMeans 聚类作业")
    parser.add_argument("--run-id", help="算法 run id，终态上报用")
    parser.add_argument("--source-zarr-path", help="源 zarr 的 OSS 相对路径（也是 OSS key 前缀，算法 run 的 out_path）")
    parser.add_argument("--warm-up", action="store_true", help="镜像构建期预热：用合成数据跑一遍 UMAP，预编译 numba 缓存")
    args = parser.parse_args()

    # --- 构建期预热分支（--warm-up） --------------------------------------------

    if args.warm_up:
        warm_up()
        return 0

    # --- 入参与环境变量校验（配置类错误统一退出码 64） --------
    try:
        run_id = int(args.run_id or "")
    except ValueError:
        run_id = 0
    oss_prefix = (args.source_zarr_path or "").rstrip("/")
    if run_id <= 0 or not (oss_prefix.endswith(".zarr") and valid_path(oss_prefix)):
        logger.error("invalid arguments: run_id=%r source_zarr_path=%r",
                     args.run_id, args.source_zarr_path)
        return 64
    results_prefix = os.environ.get("OSS_RESULTS_PREFIX", "hpc-clustering")
    manifest_key = f"{results_prefix}/{run_id}/manifest.json"
    if not valid_path(results_prefix) or manifest_key.startswith(oss_prefix + "/"):
        logger.error("manifest must use a valid prefix outside the source Zarr")
        return 64
    missing = missing_oss_environment()
    if missing:
        logger.error("missing required environment variables: %s", ", ".join(missing))
        return 64
    logger.info("hpc-clustering: run_id=%s, source=%s", run_id, oss_prefix)
    callback_variable = "CLUSTERING_FC_CALLBACK_URL"
    manifest = {
        "run_id": run_id, "source_zarr_path": oss_prefix, "is_success": False,
        "error_type": None, "error_message": None, "sampling": None,
        "image_git_sha": os.environ.get("IMAGE_GIT_SHA"),
    }
    runtime.configure_job("clustering", manifest_key, manifest, callback_variable)
    # RSS 构成高水位采样尽早启动：覆盖下载重读与 UMAP 分配全程
    _start_memory_sampler()

    # --- 作业流水线：列举源 zarr → 并发下载 → UMAP → 增量回传 -------------------

    stage = "list_source_zarr"
    try:
        objects = _list_source_objects(oss_prefix)
        if not objects:
            raise FileNotFoundError(
                f"Source zarr not found: no objects under "
                f"oss://{os.environ['OSS_BUCKET_NAME']}/{oss_prefix}")
        source_size = sum(o["size"] for o in objects)
        logger.info("source zarr: %d objects, %.2fMB", len(objects), source_size / 1024 / 1024)

        # 数组 chunk 级下载排除：只跳排除数组的数据块，元数据仍下载
        download_objects, skipped_files, skipped_bytes = _split_download_objects(objects, oss_prefix)
        download_size = source_size - skipped_bytes
        if skipped_files:
            logger.info(
                "download exclusion: skip %d chunk files %.2fMB of arrays [%s], "
                "%d objects %.2fMB to download",
                skipped_files, skipped_bytes / 1024 / 1024,
                ",".join(sorted(OSS_DOWNLOAD_EXCLUDE_ARRAYS)),
                len(download_objects), download_size / 1024 / 1024,
            )

        # 作业只有一块按规格分配的系统盘：目录按 run_id 隔离，空间不足直接失败
        stage = "prepare_workspace"
        work_root = prepare_work_directory(f"hpc-clustering-{run_id}-", download_size)
        local_source = work_root / Path(oss_prefix).name

        stage = "download_source_zarr"
        _download_objects(download_objects, local_source, oss_prefix, download_size)
        # 下载的 page cache（含未回写脏页）计入 cgroup 配额；趁 UMAP 尚未分配
        # 大块内存前丢弃，避免与后续内存冲击叠加触发 OOM kill
        _drop_file_cache(local_source)

        # 下载后对本地副本做快照，作为增量回传的基线
        before_snapshot = _snapshot_dir(local_source)

        stage = "calculate"
        with chdir(work_root), runtime.calculation():
            manifest["sampling"] = _run_umap(str(local_source), work_root)

        stage = "prepare_writeback"
        # 增量回传只上传新增或改写的文件。
        after_snapshot = _snapshot_dir(local_source)
        changed_files = _diff_snapshot(before_snapshot, after_snapshot)
        logger.info("zarr changed files: %d (total %d)", len(changed_files), len(after_snapshot))
        if changed_files:
            stage = "write_back_source_zarr"
            logger.info("Zarr writeback started prefix=%r objects=%s", oss_prefix, len(changed_files))
            uploaded_files, uploaded_bytes = upload_files(
                local_source, (local_source / path for path in changed_files),
                oss_prefix, OSS_UPLOAD_MAX_WORKERS)
            logger.info("incremental upload done: %d files %.2fMB",
                        uploaded_files, uploaded_bytes / 1024 / 1024)
        else:
            logger.info("no changed files, skip upload")

        manifest["is_success"] = True
    except Exception as exc: # pylint: disable=broad-except
        logger.exception("umap analysis failed run_id=%s stage=%s", run_id, stage)
        manifest.update(error_type=type(exc).__name__, error_message=str(exc))

    # --- 终态上报与退出码 -------------------------------------------------------

    manifest.update(peak_rss_mib=_peak_rss_mib(), proc_memory=_proc_memory_mib(),
                    major_faults=resource.getrusage(resource.RUSAGE_SELF).ru_majflt)
    manifest_ok = report_result(manifest_key, manifest, "clustering", callback_variable)
    if manifest["is_success"]:
        logger.info("umap analysis completed: run_id=%s", run_id)
    return runtime.result_exit_code(manifest, manifest_ok)


# ---------------------------------------------------------------------------
# 源数据列举、磁盘检查与并发下载
# ---------------------------------------------------------------------------

def _list_source_objects(oss_prefix: str) -> list[dict]:
    """按页列举对象并校验本地映射；元数据内存随对象数增长，不读取对象内容。"""
    objects = []
    prefix = oss_prefix + "/"
    for obj in oss_objects(oss_prefix):
        if obj.key.endswith("/"):
            continue
        if not obj.key.startswith(prefix) or not valid_path(obj.key[len(prefix):]):
            raise ValueError(f"Object key cannot be mapped to a local file: {obj.key!r}")
        objects.append({"key": obj.key, "size": obj.size, "etag": obj.etag})
    return objects


def _split_download_objects(objects: list[dict], oss_prefix: str) -> tuple[list[dict], int, int]:
    """只排除已核实不用读取的数组数据，保留 Zarr v2/v3 元数据。"""
    unsupported = OSS_DOWNLOAD_EXCLUDE_ARRAYS - _UNUSED_ARRAYS
    if unsupported:
        raise ValueError(f"Arrays are not verified safe to exclude: {sorted(unsupported)}")
    if not OSS_DOWNLOAD_EXCLUDE_ARRAYS:
        return objects, 0, 0
    spectra_metadata = {f"{oss_prefix}/spectra/intensity/{name}" for name in ("zarr.json", ".zarray")}
    if not any(obj["key"] in spectra_metadata for obj in objects):
        return objects, 0, 0
    kept = []
    skipped_files = skipped_bytes = 0
    for obj in objects:
        rel = obj["key"][len(oss_prefix) + 1:]
        excluded = (
            Path(rel).name not in _ZARR_METADATA_FILES
            and any(rel.startswith(f"{array}/") for array in OSS_DOWNLOAD_EXCLUDE_ARRAYS)
        )
        if excluded:
            skipped_files += 1
            skipped_bytes += obj["size"]
        else:
            kept.append(obj)
    return kept, skipped_files, skipped_bytes


def _download_objects(objects: list[dict], source_root: Path, oss_prefix: str, total_bytes: int) -> None:
    """8 worker 并发下载；单个对象经 If-Match/大小/ETag 校验后原子替换目标文件。"""
    source_root.mkdir(parents=True, exist_ok=True)
    # 临时文件位于 Zarr 之外，避免与合法对象名冲突
    partial_root = source_root.parent / ".download_parts"
    partial_root.mkdir()

    def download_one(obj: dict) -> int:
        dst = source_root / obj["key"][len(oss_prefix) + 1:]
        dst.parent.mkdir(parents=True, exist_ok=True)
        return download_object(obj, dst, partial_root)

    done_bytes = done_count = 0
    file_iterator = iter(objects)
    with ThreadPoolExecutor(max_workers=OSS_DOWNLOAD_MAX_WORKERS) as executor:
        while True:
            batch = list(islice(file_iterator, OSS_DOWNLOAD_SUBMIT_BATCH))
            if not batch:
                break
            futures = [executor.submit(download_one, obj) for obj in batch]
            try:
                for future in as_completed(futures):
                    done_bytes += future.result()
                    done_count += 1
            except Exception:
                for future in futures:
                    future.cancel()
                raise
            logger.info("download progress: %d/%d objects, %.2f/%.2fMiB",
                        done_count, len(objects), done_bytes / 2**20, total_bytes / 2**20)



def drop_file_cache(root: Path) -> None:
    """对本地目录全部文件 posix_fadvise(DONTNEED)，丢弃下载占用的 page cache。
    下载产生的文件缓存也占用容器内存配额，在 UMAP 分配矩阵前提示系统回收。
    """
    if not hasattr(os, "posix_fadvise"):
        # 部分 Python 构建（如 python.org 的 macOS 版）未暴露 posix_fadvise；
        # 本地调试环境无 cgroup 配额压力，直接跳过
        return
    files = 0
    for path in root.rglob("*"):
        if not path.is_file():
            continue
        fd = os.open(path, os.O_RDONLY)
        try:
            os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED) # type: ignore # pylint: disable=E1101
        finally:
            os.close(fd)
        files += 1
    logger.info("file cache dropped: %d files under %s", files, root)


_drop_file_cache = drop_file_cache


# ---------------------------------------------------------------------------
# 抽样预算与 UMAP 计算
# ---------------------------------------------------------------------------

def _available_memory_mb() -> int:
    """作业可用内存（MiB）：MEMORY_LIMIT_MB 环境变量 > cgroup 限制 > 2048 兜底。"""
    override = os.environ.get("MEMORY_LIMIT_MB")
    if override:
        value = int(override)
        if value > 0:
            logger.info("memory limit: MEMORY_LIMIT_MB=%dMiB", value)
            return value
        logger.warning("ignoring non-positive MEMORY_LIMIT_MB=%r", override)
    # cgroup v2: memory.max（未设限制时为 "max"）；v1: memory.limit_in_bytes（未设时为天文数字）
    for path in ("/sys/fs/cgroup/memory.max", "/sys/fs/cgroup/memory/memory.limit_in_bytes"):
        try:
            text = Path(path).read_text().strip() # pylint: disable=unspecified-encoding
        except OSError:
            continue
        if text and text != "max":
            value = int(text)
            if value < 1 << 50:
                logger.info("memory limit: %s=%dMiB", path, value // 2**20)
                return value // 2**20
    logger.warning("memory limit unknown; assuming 2048MiB")
    return 2048


def select_anchor_sample_size(memory_mib: int) -> int:
    """按候选或实际内存限制递归初始化的 PCA 锚点行数。"""
    if memory_mib <= 4096:
        return 1024
    if memory_mib <= 8192:
        return 2048
    return UMAP_ANCHOR_SAMPLE_SIZE


def select_transform_batch_size(n_features: int) -> int:
    """按单批 ≤ 64 MiB 限幅 transform 批大小，避免宽矩阵在映射阶段出现额外尖峰。"""
    if n_features <= 0:
        return UMAP_TRANSFORM_BATCH_MIN
    row_bytes = 4 * n_features
    rows = UMAP_TRANSFORM_BATCH_BUDGET_MIB * 2**20 // row_bytes
    return max(UMAP_TRANSFORM_BATCH_MIN, min(UMAP_TRANSFORM_BATCH_MAX, rows))


def umap_stage_peaks_mib(
    n_fit: int,
    n_total: int,
    n_features: int,
    *,
    full_fit: bool,
    anchor_sample_size: int = UMAP_ANCHOR_SAMPLE_SIZE,
    transform_batch_size: int | None = None,
) -> dict[str, Fraction]:
    """计算 UMAP 各阶段预测峰值内存（MiB）：NN Descent、Anchor PCA 与抽样 Transform。"""
    base_mib = UMAP_BASE_MIB if full_fit else UMAP_BASE_MIB + UMAP_SAMPLED_RESERVE_MIB
    row_mib = Fraction(4 * n_features, 2**20)
    matrix_mib = n_fit * row_mib
    row_fit_mib = Fraction(n_fit, 1024) * UMAP_FIT_ROW_KIB
    row_tot_mib = Fraction(n_total, 1024) * UMAP_TOTAL_ROW_KIB

    if UMAP_SQ8_MIN_FEATURES <= n_features <= UMAP_SQ8_MAX_FEATURES:
        sq8_extra = max(
            UMAP_SQ8_CODES_MULTIPLIER * matrix_mib,
            min(n_fit, UMAP_SQ8_CLIP_SAMPLE_ROWS) * row_mib,
        )
    else:
        sq8_extra = Fraction(0)
    nn_mib = base_mib + row_fit_mib + row_tot_mib + UMAP_NN_MATRIX_MULTIPLIER * matrix_mib + sq8_extra

    effective_anchor = min(anchor_sample_size, n_fit)
    anchor_mib = effective_anchor * row_mib
    live_mult = UMAP_ANCHOR_LIVE_FULL if full_fit else UMAP_ANCHOR_LIVE_SAMPLED
    anchor_mult = (
        UMAP_ANCHOR_ALIAS_MULTIPLIER if effective_anchor == n_fit else UMAP_ANCHOR_COPY_MULTIPLIER
    )
    anc_mib = base_mib + row_tot_mib + live_mult * matrix_mib + anchor_mult * anchor_mib

    stages = {"nn": nn_mib, "anchor": anc_mib}
    if not full_fit:
        batch_size = (
            select_transform_batch_size(n_features)
            if transform_batch_size is None
            else transform_batch_size
        )
        query_rows = min(batch_size, max(0, n_total - n_fit))
        query_mib = query_rows * row_mib
        stages["transform"] = (
            base_mib
            + row_fit_mib
            + row_tot_mib
            + UMAP_TRANSFORM_MATRIX_MULTIPLIER * matrix_mib
            + UMAP_TRANSFORM_QUERY_MULTIPLIER * query_mib
        )
    return stages


def predict_full_umap_peak_mib(
    n_pixels: int,
    n_features: int,
    *,
    anchor_sample_size: int = UMAP_ANCHOR_SAMPLE_SIZE,
) -> Fraction:
    """预测全量峰值（MiB）。选机时传入 select_anchor_sample_size(候选内存 MiB)。"""
    stages = umap_stage_peaks_mib(
        n_pixels, n_pixels, n_features, full_fit=True, anchor_sample_size=anchor_sample_size,
    )
    return max(stages.values())


def _max_sampled_fit_rows(
    n_pixels: int,
    n_features: int,
    usable_mib: Fraction,
    *,
    anchor_sample_size: int,
    transform_batch_size: int,
) -> int:
    """三阶段峰值对 n_fit 严格单调递增，二分求不超过可用内存红线的最大拟合行数。"""
    lo, hi = 0, max(0, n_pixels - 1)
    while lo < hi:
        mid = (lo + hi + 1) // 2
        stages = umap_stage_peaks_mib(
            mid,
            n_pixels,
            n_features,
            full_fit=False,
            anchor_sample_size=anchor_sample_size,
            transform_batch_size=transform_batch_size,
        )
        if max(stages.values()) <= usable_mib:
            lo = mid
        else:
            hi = mid - 1
    return lo


def spectrum_count(dm) -> int:
    """返回与 MassFlow 采样一致的原始命中谱条数（含重复坐标，避免低估抽样矩阵）。"""
    raw = int(getattr(dm, "current_spectrum_num", 0) or 0)
    return max(len(dm.ms), raw)


def select_umap_sampling(n_pixels: int, n_features: int) -> dict:
    """按三阶段峰值内存模型决定全量或抽样拟合行数及 transform 批大小。"""
    row_bytes = 4 * n_features
    full_matrix_bytes = n_pixels * row_bytes
    memory_mib = _available_memory_mb()
    anchor_size = select_anchor_sample_size(memory_mib)
    batch_size = select_transform_batch_size(n_features)
    fixed = int(os.environ.get("UMAP_FULL_MATRIX_MB") or 0)

    if fixed > 0:
        logger.info("matrix budget: UMAP_FULL_MATRIX_MB=%dMiB (fixed)", fixed)
        sample_count = min(n_pixels, fixed * 2**20 // row_bytes)
        full_fit = sample_count == n_pixels
        mode = "fixed"
        budget_mib = fixed
        stages = umap_stage_peaks_mib(
            sample_count,
            n_pixels,
            n_features,
            full_fit=full_fit,
            anchor_sample_size=anchor_size,
            transform_batch_size=batch_size,
        )
    else:
        usable_mib = memory_mib * UMAP_MEMORY_SAFETY
        full_stages = umap_stage_peaks_mib(
            n_pixels,
            n_pixels,
            n_features,
            full_fit=True,
            anchor_sample_size=anchor_size,
        )
        if max(full_stages.values()) <= usable_mib:
            mode = "full"
            sample_count = n_pixels
            stages = full_stages
        else:
            mode = "sampled"
            sample_count = _max_sampled_fit_rows(
                n_pixels,
                n_features,
                usable_mib,
                anchor_sample_size=anchor_size,
                transform_batch_size=batch_size,
            )
            stages = umap_stage_peaks_mib(
                sample_count,
                n_pixels,
                n_features,
                full_fit=False,
                anchor_sample_size=anchor_size,
                transform_batch_size=batch_size,
            )
        budget_mib = math.ceil(sample_count * row_bytes / 2**20) if sample_count > 0 else 0

    ratio = 1.0 if sample_count == n_pixels else sample_count / n_pixels
    # MassFlow 用 ceil(N * ratio) 计算样本数；避免浮点舍入使预算多出一行。
    if 0 < sample_count < n_pixels and math.ceil(n_pixels * ratio) > sample_count:
        ratio = math.nextafter(ratio, 0.0)
    predicted_peak_mib = round(float(max(stages.values())), 1)
    stage_summary = {name: round(float(value), 1) for name, value in stages.items()}
    effective_anchor = min(anchor_size, sample_count)
    logger.info(
        "UMAP mode=%s pixels=%d features=%d full=%.2fMiB samples=%d ratio=%.6f sample=%.2fMiB "
        "batch=%d anchor=%d memory=%s predicted_peak=%.1fMiB stages=%s",
        mode, n_pixels, n_features, full_matrix_bytes / 2**20, sample_count, ratio,
        sample_count * row_bytes / 2**20, batch_size, effective_anchor,
        f"{memory_mib}MiB", predicted_peak_mib, stage_summary,
    )
    return {
        "mode": mode,
        "pixels": n_pixels,
        "features": n_features,
        "full_matrix_mib": round(full_matrix_bytes / 2**20, 2),
        "budget_mib": budget_mib,
        "samples": sample_count,
        "ratio": ratio,
        "sample_matrix_mib": round(sample_count * row_bytes / 2**20, 2),
        "transform_batch_size": batch_size,
        "anchor_sample_size": effective_anchor,
        "memory_limit_mib": memory_mib,
        "predicted_peak_mib": predicted_peak_mib,
        "stage_peaks_mib": stage_summary,
    }


def _select_sample_ratio(dm) -> dict:
    if dm.storage_mode != "continuous":
        raise ValueError("UMAP requires continuous spectra with a shared m/z axis")
    n_pixels = spectrum_count(dm)
    n_features = len(dm.ms.shared_mz_list)
    if n_pixels < 5 or n_features == 0:
        raise ValueError("3-D UMAP requires at least 5 spectra and a non-empty m/z axis")
    sampling = select_umap_sampling(n_pixels, n_features)
    if sampling["samples"] < 5:
        raise ValueError("UMAP sample memory budget cannot fit 5 spectra")
    return sampling


def plot_hpc_umap(dm, **kwargs) -> None:
    """聚类和预览共用的 UMAP 诊断开关，保留旧镜像的调用方式。"""
    from massflow.segmentation import plot_umap_image  # pylint: disable=import-outside-toplevel

    params = signature(plot_umap_image).parameters
    if "umap_anchor_sample_size" in kwargs and "umap_anchor_sample_size" not in params:
        kwargs.pop("umap_anchor_sample_size")

    if os.environ.get("UMAP_VERBOSE", "1") == "0":
        plot_umap_image(dm, **kwargs)
        return

    logger.info("UMAP diagnostics massflow=%s image_git_sha=%s memory_limit_mb=%s cgroup=%s",
                version("massflow"), os.environ.get("IMAGE_GIT_SHA"),
                os.environ.get("MEMORY_LIMIT_MB"), _cgroup_memory())
    if "umap_verbose" in params:
        kwargs["umap_verbose"] = True
    else:
        # 已发布的 massflow 0.1.3 尚无 umap_verbose，仍可从作业侧定位长耗时阶段。
        packages = ("umap-learn", "pynndescent", "numba", "numpy", "scipy", "scikit-learn")
        logger.warning("MassFlow lacks umap_verbose; using HPC sampling only. %s",
                       " ".join(f"{name}={version(name)}" for name in packages))

    stopped = threading.Event()
    sampler = threading.Thread(target=_sample_umap, args=(threading.get_ident(), stopped), daemon=True)
    sampler.start()
    try:
        plot_umap_image(dm, **kwargs)
    finally:
        stopped.set()
        sampler.join()
        logger.info("UMAP diagnostics end peak_rss_mib=%.1f cgroup=%s", _peak_rss_mib(), _cgroup_memory())


def _run_umap(local_source: str, work_dir: Path) -> dict:
    """打开本地 zarr 副本执行 UMAP：结果写回副本内部（analysis/umap），并输出 RGB 空间图。
    返回本次采样决策；UMAP 失败时抛出，不返回。"""
    # MassFlow 导入会创建 logs/，须等调用方切换到工作目录后再导入。
    from massflow.data_manager import MSDataManagerZarr # pylint: disable=import-outside-toplevel

    dm = MSDataManagerZarr(filepath=local_source)
    try:
        dm.load_head_data()
        sampling = _select_sample_ratio(dm)
        plot_hpc_umap(
            dm,
            save_matrix="zarr",
            sample_ratio=sampling["ratio"],
            transform_batch_size=sampling["transform_batch_size"],
            umap_anchor_sample_size=sampling["anchor_sample_size"],
            output_path=str(work_dir / "umap_image.jpg"),
        )
    finally:
        dm.close()
    return sampling


# ---------------------------------------------------------------------------
# 本地 Zarr 快照与增量差异
# ---------------------------------------------------------------------------

def _snapshot_dir(root: Path) -> dict:
    """记录目录下所有文件的 {相对路径: (大小, mtime_ns)}，作为增量回传基线。"""
    snapshot = {}
    for path in local_files(root):
        st = path.stat()
        snapshot[path.relative_to(root).as_posix()] = (st.st_size, st.st_mtime_ns)
    return snapshot


def _diff_snapshot(before: dict, after: dict) -> list[str]:
    """求出新增或 (大小, mtime) 变化的相对路径。

    同路径被改写的元数据文件（如 .zattrs）也会被捕获。
    """
    return sorted(rel for rel, meta in after.items() if before.get(rel) != meta)


# ---------------------------------------------------------------------------
# 进程内存与 UMAP 运行诊断
# ---------------------------------------------------------------------------

# 采样线程维护的 /proc/self/status 高水位（kB）：VmRSS / RssAnon / RssFile。
# 采样是下界：瞬时尖峰可能漏采
_proc_peak = {"VmRSS": 0, "RssAnon": 0, "RssFile": 0}


def _peak_rss_mib() -> float:
    """进程峰值 RSS（MiB）；macOS 的 ru_maxrss 单位是字节，Linux 是 KiB。"""
    rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return round(rss / 2**20 if sys.platform == "darwin" else rss / 1024, 1)


def _read_status_kb() -> dict[str, int]:
    """/proc/self/status 的 VmRSS/RssAnon/RssFile（kB）；不可读（非 Linux）返回空。"""
    try:
        text = Path("/proc/self/status").read_text() # pylint: disable=unspecified-encoding
    except OSError:
        return {}
    status = {}
    for line in text.splitlines():
        key, _, rest = line.partition(":")
        if key in ("VmRSS", "RssAnon", "RssFile"):
            status[key] = int(rest.split()[0])
    return status


def _cgroup_memory() -> dict:
    """读取容器可见的 cgroup v2 内存计数，容量单位为字节。"""
    counters = {}
    for name in ("memory.max", "memory.current", "memory.peak", "memory.events"):
        try:
            counters[name] = " ".join((Path("/sys/fs/cgroup") / name).read_text(encoding="ascii").split())
        except OSError:
            counters[name] = "unavailable"
    return counters


def _umap_stack(thread_id: int, report_components: bool) -> tuple[str, bool]:
    """仅记录函数位置，复用最外层谱初始化已有的分量标签，不重复建图。"""
    frame = sys._current_frames()[thread_id]
    stack = []
    labels = None
    while frame is not None:
        module = frame.f_globals.get("__name__")
        name = frame.f_code.co_name
        stack.append(f"{module}.{name}:{frame.f_lineno}")
        if report_components and module == "umap.spectral" and name == "_spectral_layout":
            labels = frame.f_locals.get("labels")
        if name == "plot_hpc_umap":
            break
        frame = frame.f_back
    if labels is not None:
        import numpy as np  # pylint: disable=import-outside-toplevel

        sizes = np.bincount(labels)
        logger.info("UMAP spectral graph nodes=%d components=%d largest=%d singletons=%d",
                    labels.size, sizes.size, sizes.max(), np.count_nonzero(sizes == 1))
    return " > ".join(reversed(stack)), labels is not None


def _sample_umap(thread_id: int, stopped: threading.Event) -> None:
    """每 30 秒记录进程平均占用核数、内存和 UMAP 调用线程的 Python 栈。"""
    started = previous = time.monotonic()
    cpu = time.process_time()
    report_components = True
    while not stopped.wait(30):
        now, current_cpu = time.monotonic(), time.process_time()
        stack, reported = _umap_stack(thread_id, report_components)
        if reported:
            report_components = False
        logger.info(
            "UMAP elapsed_s=%.1f cpu_cores=%.2f rss_kib=%s peak_rss_mib=%.1f major_faults=%d "
            "cgroup=%s stack=%s",
            now - started, (current_cpu - cpu) / (now - previous), _read_status_kb(),
            _peak_rss_mib(), resource.getrusage(resource.RUSAGE_SELF).ru_majflt,
            _cgroup_memory(), stack,
        )
        previous, cpu = now, current_cpu


def _start_memory_sampler(interval_seconds: float = 0.5) -> None:
    """守护线程采样进程 RSS 构成高水位；/proc/self/status 不可读则不启动。"""

    def sample() -> None:
        while True:
            for key, value in _read_status_kb().items():
                _proc_peak[key] = max(_proc_peak[key], value)
            time.sleep(interval_seconds)

    if not _read_status_kb():
        return
    threading.Thread(target=sample, daemon=True).start()


def _proc_memory_mib() -> dict | None:
    """manifest 的进程 RSS 构成（MiB）：采样高水位的总量与 anon/file 分项。
    不可读环境返回 None。"""
    if not _proc_peak["VmRSS"]:
        return None
    mib = 1024.0
    return {
        "rss_peak_mib": round(_proc_peak["VmRSS"] / mib, 1),
        "anon_peak_mib": round(_proc_peak["RssAnon"] / mib, 1),
        "file_peak_mib": round(_proc_peak["RssFile"] / mib, 1),
    }


# ---------------------------------------------------------------------------
# 镜像构建期预热：合成数据 + 跑一遍 UMAP 预编译 numba
# ---------------------------------------------------------------------------

def _write_synthetic_zarr(path: Path) -> Path:
    """生成一个迷你合成 MSI Zarr，供镜像构建期预热使用."""
    # 合成数据依赖只在镜像预热时加载，并在切换工作目录后导入 MassFlow。
    import numpy as np # pylint: disable=import-outside-toplevel
    from massflow.msi_zarr.writer import MSIZarrWriter # pylint: disable=import-outside-toplevel

    rng = np.random.default_rng(0)
    width, height, mz = 12, 10, np.linspace(100, 500, 40)
    writer = MSIZarrWriter(str(path), row_axis="ion", encoding="continuous", metadata=None,
                           width=width, height=height, include_spectra=True)
    for y in range(1, height + 1):
        for x in range(1, width + 1):
            writer.add_spectrum(mz, rng.random(mz.size, dtype=np.float32) + (x > width // 2),
                                (x, y, 1))
    writer.finalize()
    writer.close()
    return path


def warm_up() -> None:
    """镜像构建期跑一遍合成数据 UMAP，把 numba 编译缓存与 matplotlib 字体缓存写进镜像层."""
    with tempfile.TemporaryDirectory() as directory:
        previous = os.getcwd()
        os.chdir(directory)  # MassFlow 导入时会在当前目录建 logs/
        try:
            _run_umap(str(_write_synthetic_zarr(Path(directory) / "warmup.zarr")), Path(directory))
        finally:
            os.chdir(previous)


if __name__ == "__main__":
    raise SystemExit(runtime.worker_main(main))
