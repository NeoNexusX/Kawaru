# -*- coding: utf-8 -*-
"""
HPC 算法预处理作业（E-HPC INSTANT 容器）。

main：容器命令行入口，输入 --run-id / --imzml-path / --config-json / --output-path
（可选 --metadata-json）：从 OSS 下载 imzML/ibd 输入对（顺序流式下载，经条件 GET
If-Match、大小及 ETag 校验后原子替换目标文件）、执行 MassFlow 预处理管线
（基线校正/降噪/归一化/寻峰/峰对齐按配置启用）、输出 zarr 以 8 worker 并行上传
到 OSS 输出前缀；终态写 manifest.json 到 OSS，配置了回调环境变量时同时回调主服务
algorithm 端点（成功时带 out_path/output_size）。失败时尽力
清理已上传的部分输出对象；系统盘剩余空间不足时直接报 ENOSPC。
warm_up（--warm-up）：镜像构建期入口，用合成 imzML 跑一遍全算法管线，把 numba
编译缓存预写进镜像层。

退出码：0 成功 / 2 管线失败 / 3 manifest 上传失败 / 124 外层 IO 超时 / 64 配置或凭证错误。

环境变量：
    OSS_BUCKET_NAME / OSS_ENDPOINT_URL            OSS bucket / endpoint（必填）
    ALIBABA_CLOUD_ACCESS_KEY_ID / ALIBABA_CLOUD_ACCESS_KEY_SECRET /
    ALIBABA_CLOUD_SECURITY_TOKEN                  提交方经作业环境变量传入的 STS 临时凭证（必填）；
                                                  INSTANT 单个环境变量值上限 256 字符，token 可
                                                  分块为 OSS_TOKEN_0..n 传入，本变量未设时按序号拼回
    ALGORITHM_FC_CALLBACK_URL / CALLBACK_TOKEN    可选回调；不设则只写 manifest
    OSS_RESULTS_PREFIX                            manifest 归档前缀，默认 hpc-algorithm
    WORK_ROOT                                     工作目录父目录，默认 /tmp（系统盘）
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

# 容器依赖由 HPC/image/requirements.txt 安装；本地检查环境可能未安装 pydantic。
from pydantic import BaseModel, Field  # pylint: disable=E0401 # pyright: ignore[reportMissingImports]

logger = logging.getLogger()

OSS_UPLOAD_MAX_WORKERS = 8

# ---------------------------------------------------------------------------
# 算法参数模型（与主服务 models/processing_models.py 保持一致）
# ---------------------------------------------------------------------------

class PeakPickParams(BaseModel):
    """峰检测参数。"""

    method: str = Field(default="diff")
    snr: float = Field(default=2.0, gt=0)
    return_type: str = Field(default="height")
    width: int = Field(default=5, ge=1)
    backend: str = Field(default="python")


class NormalizationParams(BaseModel):
    """归一化参数。"""

    method: str = Field(default="tic_numba")
    scale: float | None = None
    ref: float | None = None
    ref_tolerance: float = Field(default=0.1, ge=0)


class PeakAlignParams(BaseModel):
    """峰对齐参数。"""

    reference: object | None = None  # np.ndarray | None，默认 None 时自动计算
    tolerance: float | None = None
    units: str = Field(default="ppm")
    binfun: str = Field(default="min")
    binratio: float = Field(default=2.0, gt=0)
    min_count: int | None = None
    min_frequency: float | None = Field(default=0.01)


class NoiseReductionParams(BaseModel):
    """平滑降噪参数。"""

    method: str = Field(default="gaussian_numba")
    window: int = Field(default=5, gt=0)
    sd: float | None = None
    polyorder: int = Field(default=3, ge=0)
    deriv: int = Field(default=0, ge=0)
    delta: float = Field(default=1.0, gt=0)


class BaselineCorrectionParams(BaseModel):
    """基线校正参数。"""

    method: str = Field(default="locmin_numba")


class ProcessingAlgorithmsConfig(BaseModel):
    """预处理算法配置；字段为 None 时不执行对应算法。"""

    peak_pick: PeakPickParams | None = None
    normalization: NormalizationParams | None = None
    peak_align: PeakAlignParams | None = None
    noise_reduction: NoiseReductionParams | None = None
    baseline_correction: BaselineCorrectionParams | None = None


def main() -> int:
    """容器命令行入口；返回进程退出码（见模块 docstring）。"""

    # --- 命令行参数解析与日志配置 ---------------------------------------------

    parser = argparse.ArgumentParser(description="HPC 算法预处理作业")
    parser.add_argument("--run-id", help="算法处理 run id，终态上报用")
    parser.add_argument("--imzml-path", help="源 imzML 文件的 OSS 相对路径（ibd 按同名推导）")
    parser.add_argument("--config-json", help="算法配置 JSON 字符串（ProcessingAlgorithmsConfig）")
    parser.add_argument("--output-path", help="处理结果的 OSS 输出路径（如 processed/run_xxx.zarr）")
    parser.add_argument("--metadata-json", default="", help="可选，写入输出 zarr 的附加元数据 JSON 对象")
    parser.add_argument("--warm-up", action="store_true", help="镜像构建期预热：用合成数据跑一遍全算法管线")
    args = parser.parse_args()

    # --- 构建期预热分支（--warm-up） -------------------------------------------

    if args.warm_up:
        warm_up()
        return 0

    # --- 入参与环境变量校验（配置类错误统一退出码 64） ------------------------

    imzml_path = (args.imzml_path or "").rstrip("/")
    ibd_path = imzml_path.removesuffix(".imzML") + ".ibd"
    output_path = (args.output_path or "").rstrip("/")
    results_prefix = os.environ.get("OSS_RESULTS_PREFIX", "hpc-algorithm")
    try:
        run_id = int(args.run_id or "")
        config = ProcessingAlgorithmsConfig.model_validate_json(args.config_json or "")
        metadata = json.loads(args.metadata_json or "{}")
        if (run_id <= 0 or not imzml_path.endswith(".imzML") or not valid_path(imzml_path)
                or not valid_path(results_prefix) or not isinstance(metadata, dict)):
            raise ValueError("invalid run id, imzML path, manifest prefix or metadata")
        manifest_key = f"{results_prefix}/{run_id}/manifest.json"
        validate_output(output_path, (imzml_path, ibd_path, manifest_key))
    except ValueError as exc:
        logger.error("invalid configuration: %s", exc)
        return 64
    missing = missing_oss_environment()
    if missing:
        logger.error("missing required environment variables: %s", ", ".join(missing))
        return 64
    logger.info("hpc-algorithm: run_id=%s, imzml=%s, output=%s", run_id, imzml_path, output_path)
    callback_variable = "ALGORITHM_FC_CALLBACK_URL"
    manifest = {
        "run_id": run_id, "imzml_path": imzml_path, "output_path": output_path,
        "output_size": None, "is_success": False, "error_type": None, "error_message": None,
        "image_git_sha": os.environ.get("IMAGE_GIT_SHA"),
    }
    runtime.configure_job("algorithm", manifest_key, manifest, callback_variable)

    # --- 作业流水线：下载输入 → 预处理管线 → 上传输出 --------------------------

    stage = "inspect_inputs"
    try:
        imzml_meta = stat_object(imzml_path)
        ibd_meta = stat_object(ibd_path)
        logger.info("source files: imzML %.2fMiB, ibd %.2fMiB",
                    imzml_meta["size"] / 2**20, ibd_meta["size"] / 2**20)

        # 作业只有一块按规格分配的系统盘：目录按 run_id 隔离，空间不足直接失败
        stage = "prepare_workspace"
        work_root = prepare_work_directory(f"hpc-algorithm-{run_id}-",
                                           imzml_meta["size"] + ibd_meta["size"])
        input_dir = work_root / "input"
        input_dir.mkdir()
        temp_dir = work_root / "temp"
        temp_dir.mkdir()

        local_imzml = input_dir / Path(imzml_path).name
        result_dir = work_root / "result.zarr"
        stage = "download_inputs"
        download_object(imzml_meta, local_imzml, work_root)
        download_object(ibd_meta, local_imzml.with_suffix(".ibd"), work_root)

        stage = "calculate"
        with chdir(work_root), runtime.calculation():
            _run_algorithm_pipeline(str(local_imzml), config, str(result_dir), str(temp_dir), metadata)

        stage = "publish_output"
        uploaded_files, output_size = publish_directory(result_dir, output_path, OSS_UPLOAD_MAX_WORKERS,
                                                       clear_existing=False)
        logger.info("output upload done: %d files %.2fMiB -> %s",
                    uploaded_files, output_size / 2**20, output_path)

        manifest.update(is_success=True, output_size=output_size)
    except Exception as exc: # pylint: disable=broad-except
        logger.exception("algorithm pipeline failed run_id=%s stage=%s", run_id, stage)
        manifest.update(error_type=type(exc).__name__, error_message=str(exc))
    # --- 终态上报与退出码 ------------------------------------------------------

    manifest_ok = report_result(manifest_key, manifest, "algorithm", callback_variable)
    if manifest["is_success"]:
        logger.info("algorithm processing completed: run_id=%s", run_id)
    return runtime.result_exit_code(manifest, manifest_ok)


# ---------------------------------------------------------------------------
# MassFlow 预处理管线
# ---------------------------------------------------------------------------

def _run_algorithm_pipeline(
    local_imzml: str,
    config: ProcessingAlgorithmsConfig,
    result_dir: str,
    temp_dir: str,
    metadata: dict,
) -> None:
    """执行 MassFlow 预处理管线，输出 zarr 写入 result_dir（由调用方上传）。"""
    # MassFlow 导入会创建 logs/，须等调用方切换到工作目录后再导入。
    from massflow.data_manager import MSDataManagerImzML # pylint: disable=import-outside-toplevel
    from massflow.preprocess import Preprocessor # pylint: disable=import-outside-toplevel

    with ExitStack() as stack:
        dm = stack.enter_context(closing(MSDataManagerImzML(filepath=local_imzml)))
        dm.load_head_data()

        is_processed = dm.ms.meta.processed
        should_output_spectra = config.peak_align is None and (
            is_processed or (dm.ms.meta.continuous and config.peak_pick is not None)
        )
        output_format = "spectra_zarr" if should_output_spectra else "ion_image_zarr"
        preprocessor = Preprocessor(
            dm,
            batch_size=256,
            output_format=output_format,
            output_path=result_dir,
            temp_dir=temp_dir,
            compute_mean_spectrum=True,
            compute_tic=True,
            compute_rms=True,
        )
        algorithms = [
            (register, params)
            for register, params in (
                (preprocessor.baseline_correction, config.baseline_correction),
                (preprocessor.noise_reduction, config.noise_reduction),
                (preprocessor.normalization, config.normalization),
                (preprocessor.peak_pick, config.peak_pick),
                (preprocessor.peak_align, config.peak_align),
            )
            if params is not None
        ]
        logger.info("pipeline configured: input_type=%s output_format=%s algorithms=%s "
                    "spectrum_count=%d", "processed" if is_processed else "continuous",
                    output_format, [register.__name__ for register, _ in algorithms], len(dm.ms))
        for register, params in algorithms:
            kwargs = params.model_dump()
            if isinstance(params, PeakAlignParams) and params.reference is not None:
                import numpy as np  # pylint: disable=import-outside-toplevel

                reference = np.asarray(params.reference, dtype=np.float64)
                if reference.ndim != 1 or not reference.size:
                    raise ValueError("peak_align.reference must be a non-empty 1-D m/z array")
                kwargs["reference"] = reference
            register(**kwargs)

        result_dm = stack.enter_context(closing(preprocessor.start()))
        if metadata:
            # 此处只输出两种 Zarr，均支持 add_metadata；start() 的返回注解包含其他格式。
            result_dm.add_metadata(metadata)  # pyright: ignore[reportAttributeAccessIssue]


# ---------------------------------------------------------------------------
# 镜像构建期预热：合成 imzML + 全算法管线预编译 numba
# ---------------------------------------------------------------------------

def _write_synthetic_imzml(base_path: Path) -> Path:
    """生成迷你合成 continuous imzML（base_path 不带扩展名，产出 .imzML/.ibd 对）."""
    # 合成数据依赖只在镜像预热时加载。
    import numpy as np # pylint: disable=import-outside-toplevel
    from pyimzml.ImzMLWriter import ImzMLWriter # pylint: disable=import-outside-toplevel

    rng = np.random.default_rng(0)
    width, height, mz_count = 6, 5, 200
    mz = np.linspace(100, 500, mz_count)
    with ImzMLWriter(str(base_path), mode="continuous") as writer:
        for y in range(1, height + 1):
            for x in range(1, width + 1):
                # 底噪上叠加两个高信噪比高斯峰，让寻峰/对齐有真实结构
                intensities = rng.random(mz_count).astype(np.float32) * 0.5
                for center, amplitude in ((150.0, 8.0), (350.0, 12.0)):
                    peak = np.exp(-((mz - center) ** 2) / (2 * 2.0**2))
                    intensities = intensities + (peak * amplitude).astype(np.float32)
                writer.addSpectrum(mz, intensities, (x, y, 1))
    return base_path.with_suffix(".imzML")


def warm_up() -> None:
    """镜像构建期用合成数据跑一遍全算法管线，把 numba 编译缓存写进镜像层."""
    config = ProcessingAlgorithmsConfig(
        baseline_correction=BaselineCorrectionParams(),
        noise_reduction=NoiseReductionParams(),
        normalization=NormalizationParams(),
        peak_pick=PeakPickParams(),
        peak_align=PeakAlignParams(),
    )
    with tempfile.TemporaryDirectory() as directory:
        previous = os.getcwd()
        os.chdir(directory)  # MassFlow 导入时会在当前目录建 logs/
        try:
            _run_algorithm_pipeline(
                str(_write_synthetic_imzml(Path(directory) / "warmup")), config,
                str(Path(directory) / "result.zarr"), str(Path(directory) / "temp"), {},
            )
        finally:
            os.chdir(previous)


if __name__ == "__main__":
    raise SystemExit(runtime.worker_main(main))
