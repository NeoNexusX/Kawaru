"""HPC 原始 imzML/ibd 转 Zarr 作业，不启用预处理算法。

从 OSS 下载输入对，在本地转换后有界并发发布到 OSS；最后写 manifest，
可选回调 RAW_CONVERT_FC_CALLBACK_URL。输出格式、TIC、平均谱和元数据沿用 FC。
退出码：0 成功 / 2 转换或发布失败 / 3 manifest 上传失败 / 124 外层 IO 超时 / 64 配置错误。
--warm-up 在镜像构建时预热 continuous 和 processed 两条转换路径。
"""

# Supervision must start before importing calculation dependencies.
if __name__ == "__main__":
    from hpc_runtime import bootstrap
    bootstrap(__file__)

import argparse
import json
import logging
import os
import tempfile
import time
from contextlib import ExitStack, chdir, closing
from pathlib import Path

import hpc_runtime as runtime
from hpc_io import (
    download_object,
    missing_oss_environment,
    prepare_work_directory,
    publish_directory,
    report_result,
    stat_object,
    valid_path,
    validate_output,
)

logger = logging.getLogger(__name__)


def main() -> int:
    """运行一次原始格式转换，凭证和存储配置与其他 HPC 作业一致。"""
    parser = argparse.ArgumentParser(description="HPC imzML/ibd 转 Zarr 作业")
    parser.add_argument("--run-id", help="原始转换 run id，正整数")
    parser.add_argument("--imzml-path", help="源 .imzML 文件的 OSS 相对 key")
    parser.add_argument("--ibd-path", help="源 .ibd 文件的 OSS key；默认按 imzML 同目录同名推导")
    parser.add_argument("--output-path", help="本次作业独占的 OSS 相对 .zarr 路径")
    parser.add_argument("--metadata-json", default="{}", help="写入 Zarr 的附加元数据 JSON 对象")
    parser.add_argument("--warm-up", action="store_true", help="构建期预热两种输入格式")
    args = parser.parse_args()
    if args.warm_up:
        warm_up()
        return 0

    imzml_path = args.imzml_path or ""
    ibd_path = args.ibd_path or imzml_path.removesuffix(".imzML") + ".ibd"
    output_path = (args.output_path or "").rstrip("/")
    results_prefix = os.environ.get("OSS_RESULTS_PREFIX", "hpc-imz-to-zarr")
    try:
        run_id = int(args.run_id or "")
        metadata = json.loads(args.metadata_json)
        workers = int(os.environ.get("PUBLISH_MAX_WORKERS", "8"))
        if (
            run_id <= 0 or workers <= 0 or not isinstance(metadata, dict)
            or not imzml_path.endswith(".imzML") or not ibd_path.endswith(".ibd")
            or not output_path.endswith(".zarr") or Path(output_path).name == ".zarr"
            or not all(valid_path(path) for path in (imzml_path, ibd_path, results_prefix))
        ):
            raise ValueError("invalid run id, paths, metadata or publish worker count")
        manifest_key = f"{results_prefix}/{run_id}/manifest.json"
        validate_output(output_path, (imzml_path, ibd_path, manifest_key))
    except ValueError as exc:
        logger.error("invalid configuration: %s", exc)
        return 64
    missing = missing_oss_environment()
    if missing:
        logger.error("missing required environment variables: %s", ", ".join(missing))
        return 64

    callback_variable = "RAW_CONVERT_FC_CALLBACK_URL"
    manifest = {
        "run_id": run_id, "imzml_path": imzml_path, "ibd_path": ibd_path,
        "output_path": output_path, "output_format": None, "output_size": None,
        "output_file_count": None, "is_success": False, "error_type": None,
        "error_message": None, "image_git_sha": os.environ.get("IMAGE_GIT_SHA"),
    }
    runtime.configure_job("conversion", manifest_key, manifest, callback_variable)
    started = time.perf_counter()
    stage = "inspect_inputs"
    try:
        imzml_meta = stat_object(imzml_path)
        ibd_meta = stat_object(ibd_path)
        stage = "prepare_workspace"
        work_root = prepare_work_directory(f"hpc-imz-to-zarr-{run_id}-",
                                           imzml_meta["size"] + ibd_meta["size"])

        stage = "download_inputs"
        local_imzml = work_root / "input.imzML"
        download_object(imzml_meta, local_imzml, work_root)
        # MassFlow 按本地同名推导 ibd，远端 key 可由 --ibd-path 单独指定。
        download_object(ibd_meta, local_imzml.with_suffix(".ibd"), work_root)
        result_dir = work_root / "result.zarr"
        stage = "calculate"
        with chdir(work_root), runtime.calculation():
            manifest["output_format"] = _convert(local_imzml, result_dir, work_root / "temp", metadata)
        stage = "publish_output"
        file_count, output_size = publish_directory(result_dir, output_path, workers, clear_existing=True)
        manifest.update(is_success=True, output_file_count=file_count, output_size=output_size)
    except Exception as exc: # pylint: disable=broad-except
        logger.exception("raw conversion failed run_id=%s stage=%s", run_id, stage)
        manifest.update(error_type=type(exc).__name__, error_message=str(exc))

    manifest_ok = report_result(manifest_key, manifest, "conversion", callback_variable)
    logger.info("raw conversion finished: run_id=%s success=%s format=%s bytes=%s files=%s seconds=%.3f",
                run_id, manifest["is_success"], manifest["output_format"], manifest["output_size"],
                manifest["output_file_count"], time.perf_counter() - started)
    return runtime.result_exit_code(manifest, manifest_ok)


# ---------------------------------------------------------------------------
# MassFlow 原始转换
# ---------------------------------------------------------------------------

def _convert(local_imzml: Path, output: Path, temp_dir: Path, metadata: dict) -> str:
    """continuous 输出 ion_image_zarr，其余输出 spectra_zarr，与 FC 保持一致。"""
    from massflow.data_manager import MSDataManagerImzML  # pylint: disable=import-outside-toplevel
    from massflow.preprocess import Preprocessor  # pylint: disable=import-outside-toplevel

    with ExitStack() as stack:
        dm = stack.enter_context(closing(MSDataManagerImzML(filepath=str(local_imzml))))
        dm.load_head_data()
        output_format = "ion_image_zarr" if dm.ms.meta.continuous is True else "spectra_zarr"
        result = stack.enter_context(closing(Preprocessor(
            dm,
            output_format=output_format,
            output_path=str(output),
            temp_dir=str(temp_dir),
            compute_mean_spectrum=True,
            compute_tic=True,
        ).start()))
        if metadata:
            result.add_metadata(metadata) # pyright: ignore[reportAttributeAccessIssue]
    return output_format


# ---------------------------------------------------------------------------
# 镜像构建期预热
# ---------------------------------------------------------------------------

def warm_up() -> None:
    """用小型 continuous/processed 输入预热两种 Zarr 输出，不访问 OSS。"""
    import numpy as np  # pylint: disable=import-outside-toplevel
    from pyimzml.ImzMLWriter import ImzMLWriter  # pylint: disable=import-outside-toplevel

    with tempfile.TemporaryDirectory() as directory:
        previous = Path.cwd()
        os.chdir(directory)
        try:
            for mode in ("continuous", "processed"):
                base = Path(directory) / mode
                with ImzMLWriter(str(base), mode=mode) as writer:
                    for x in range(1, 5):
                        mz = np.linspace(100, 500, 32 + (x if mode == "processed" else 0))
                        writer.addSpectrum(mz, np.ones(mz.size, dtype=np.float32) * x, (x, 1, 1))
                _convert(base.with_suffix(".imzML"), base.with_suffix(".zarr"),
                         Path(directory) / f"temp-{mode}", {"source": "hpc-warmup"})
        finally:
            os.chdir(previous)


if __name__ == "__main__":
    raise SystemExit(runtime.worker_main(main))
