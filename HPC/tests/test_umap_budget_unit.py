"""HPC UMAP 三阶段内存公式、采样决策与预览适配单元测试。

覆盖：
  1. 三阶段公式边界：sq8 特征维度门槛（512 / 65793）、A == N_fit vs A < N_fit（4.25 vs 5.25）、单调性
  2. 128 GiB 全量上限与 HPC/USAGE.md 参考表一致
  3. 3 条真实生产作业（4 GiB 128 号、8 GiB 113 号、128 GiB 108 号）实测零低估
  4. 动态 transform_batch_size 限幅（目标 64 MiB，夹在 [64, 1024]）
  5. select_umap_sampling 的全量/抽样/固定覆盖/ceil 舍入保护/极端小内存兜底
  6. spectrum_count 统一原始命中数口径（含重复坐标）
  7. imzml_preview 透传动态 batch、anchor 及低采样率预览

运行方式：
    .venv/bin/pytest HPC/tests/test_umap_budget_unit.py -v
"""

from __future__ import annotations

import math
import sys
from fractions import Fraction
from pathlib import Path
from types import SimpleNamespace

HPC_DIR = Path(__file__).resolve().parents[1]
HPC_SCRIPTS_DIR = str(HPC_DIR / "scripts")
if HPC_SCRIPTS_DIR not in sys.path:
    sys.path.insert(0, HPC_SCRIPTS_DIR)

import clustering_umap_kmeans as clustering  # noqa: E402
import imzml_preview as preview  # noqa: E402


def test_select_transform_batch_size_bounds_and_64mib_cap():
    assert clustering.select_transform_batch_size(1000) == 1024
    assert clustering.select_transform_batch_size(5000) == 1024
    assert clustering.select_transform_batch_size(16384) == 1024
    # F=43000 -> 64 MiB / 172000 B = 390
    b_43k = clustering.select_transform_batch_size(43000)
    assert b_43k == 390
    assert b_43k * 43000 * 4 <= 64 * 2**20
    # F=74749 -> 224
    assert clustering.select_transform_batch_size(74749) == 224
    # 极端宽矩阵下限为 64
    assert clustering.select_transform_batch_size(500000) == 64


def test_sq8_feature_boundaries_and_anchor_branch():
    # sq8 仅在 [512, 65793] 开启
    p_511 = clustering.umap_stage_peaks_mib(10000, 10000, 511, full_fit=True)["nn"]
    p_512 = clustering.umap_stage_peaks_mib(10000, 10000, 512, full_fit=True)["nn"]
    assert p_512 - p_511 > Fraction(15)  # 开启 sq8 明显跳升

    p_65793 = clustering.umap_stage_peaks_mib(10000, 10000, 65793, full_fit=True)["nn"]
    p_65794 = clustering.umap_stage_peaks_mib(10000, 10000, 65794, full_fit=True)["nn"]
    assert p_65793 - p_65794 > Fraction(2000)  # 超过 65793 跳过 sq8

    # A == N_fit (4.25x) -> A < N_fit (5.25x) 严格单调跃升
    anc_4096 = clustering.umap_stage_peaks_mib(4096, 10000, 43000, full_fit=False)["anchor"]
    anc_4097 = clustering.umap_stage_peaks_mib(4097, 10000, 43000, full_fit=False)["anchor"]
    assert anc_4097 - anc_4096 > Fraction(670)


def test_sampled_peak_strictly_monotonic_across_breakpoints():
    n_total, n_features = 16903, 43000
    batch_size = clustering.select_transform_batch_size(n_features)
    checkpoints = [1, 5, 1000, 4095, 4096, 4097, 16500, n_total - batch_size, n_total - 1]
    peaks = [
        max(
            clustering.umap_stage_peaks_mib(
                n_fit, n_total, n_features, full_fit=False, transform_batch_size=batch_size,
            ).values()
        )
        for n_fit in checkpoints
    ]
    assert all(earlier < later for earlier, later in zip(peaks, peaks[1:]))


def test_128gib_full_fit_limits_match_usage_doc():
    usable = 128 * 1024 * clustering.UMAP_MEMORY_SAFETY
    expected_mib = {
        200: 20903,
        1000: 37106,
        5000: 45539,
        43000: 47946,
        74749: 59758,
    }
    for n_features, approx_mib in expected_mib.items():
        lo, hi = 5, 100_000_000
        while lo < hi:
            mid = (lo + hi + 1) // 2
            if clustering.predict_full_umap_peak_mib(mid, n_features) <= usable:
                lo = mid
            else:
                hi = mid - 1
        max_mib = lo * n_features * 4 / 2**20
        assert abs(max_mib - approx_mib) < 2.0


def test_real_production_runs_zero_underprediction():
    # 1. 128 GiB 真实抽样作业 run_id=108：实测 peak_rss_mib=123528.3
    stages_108 = clustering.umap_stage_peaks_mib(
        133069, 712713, 74749, full_fit=False, transform_batch_size=1024,
    )
    assert float(max(stages_108.values())) >= 123528.3

    # 2. 8 GiB 真实全量作业 run_id=113：实际非零矩阵 67063x3493，实测 peak_rss_mib=3098.2
    stages_113 = clustering.umap_stage_peaks_mib(67063, 93300, 3493, full_fit=True)
    assert float(max(stages_113.values())) >= 3098.2
    assert stages_113["nn"] > stages_113["anchor"]

    # 3. 4 GiB 128 号预览失败作业：旧配置 5240x43000 A=4096 B=4096 预测应远超 4096 MiB
    stages_128_old = clustering.umap_stage_peaks_mib(
        5240, 16903, 43000, full_fit=False, transform_batch_size=4096,
    )
    assert float(max(stages_128_old.values())) > 4096.0


def test_anchor_memory_tiers():
    for memory, anchor in [(4096, 1024), (4097, 2048), (8192, 2048), (8193, 4096)]:
        assert clustering.select_anchor_sample_size(memory) == anchor


def test_select_umap_sampling_full_sampled_and_fixed(monkeypatch):
    monkeypatch.delenv("UMAP_FULL_MATRIX_MB", raising=False)

    # 128 号预览在 4 GiB 下按 1024 个锚点计算最大拟合行数
    monkeypatch.setenv("MEMORY_LIMIT_MB", "4096")
    s128 = clustering.select_umap_sampling(16903, 43000)
    assert s128["mode"] == "sampled"
    assert s128["samples"] == 3214
    assert s128["transform_batch_size"] == 390
    assert s128["anchor_sample_size"] == 1024
    assert s128["predicted_peak_mib"] <= 4096 * 0.95
    assert math.ceil(16903 * s128["ratio"]) <= s128["samples"]
    # 验证二分最优：多 1 行即超过红线
    next_peak = max(
        clustering.umap_stage_peaks_mib(
            s128["samples"] + 1, 16903, 43000, full_fit=False,
            anchor_sample_size=s128["anchor_sample_size"],
            transform_batch_size=s128["transform_batch_size"],
        ).values()
    )
    assert next_peak > 4096 * clustering.UMAP_MEMORY_SAFETY

    ultra = clustering.select_umap_sampling(2048, 466489)
    assert ultra["samples"] == ultra["anchor_sample_size"] == 176
    assert ultra["transform_batch_size"] == 64
    assert ultra["predicted_peak_mib"] <= 4096 * 0.95

    # 只有按 4 GiB 档的锚点上限估算，才能正确识别这个可全量运行的矩阵。
    small = clustering.select_umap_sampling(4400, 43000)
    assert small["mode"] == "full"
    assert small["anchor_sample_size"] == 1024
    assert clustering.predict_full_umap_peak_mib(4400, 43000) > 4096 * clustering.UMAP_MEMORY_SAFETY

    # 113 号数据（93300 x 3493）在 8 GiB 下走全量
    monkeypatch.setenv("MEMORY_LIMIT_MB", "8192")
    s113 = clustering.select_umap_sampling(93300, 3493)
    assert s113["mode"] == "full"
    assert s113["samples"] == 93300
    assert s113["anchor_sample_size"] == 2048
    assert s113["ratio"] == 1.0

    # 108 号大 Zarr（712713 x 74749）在 128 GiB 下自动抽样且压在安全线内
    monkeypatch.setenv("MEMORY_LIMIT_MB", "131072")
    s108 = clustering.select_umap_sampling(712713, 74749)
    assert s108["mode"] == "sampled"
    assert s108["samples"] == 131118
    assert s108["anchor_sample_size"] == 4096
    assert s108["transform_batch_size"] == 224
    assert s108["predicted_peak_mib"] <= 131072 * 0.95
    assert math.ceil(712713 * s108["ratio"]) <= s108["samples"]

    # 显式 UMAP_FULL_MATRIX_MB 覆盖仍生效
    monkeypatch.setenv("MEMORY_LIMIT_MB", "4096")
    monkeypatch.setenv("UMAP_FULL_MATRIX_MB", "500")
    sfixed = clustering.select_umap_sampling(16903, 43000)
    assert sfixed["mode"] == "fixed"
    assert sfixed["budget_mib"] == 500
    assert sfixed["samples"] == 500 * 2**20 // (4 * 43000)
    assert sfixed["anchor_sample_size"] == 1024


def test_select_umap_sampling_extreme_tiny_memory_returns_zero(monkeypatch):
    monkeypatch.delenv("UMAP_FULL_MATRIX_MB", raising=False)
    monkeypatch.setenv("MEMORY_LIMIT_MB", "512")
    result = clustering.select_umap_sampling(1000, 43000)
    assert result["mode"] == "sampled"
    assert result["samples"] == 0
    assert result["ratio"] == 0.0
    assert result["budget_mib"] == 0


def test_spectrum_count_uses_raw_matched_count_with_duplicate_coords():
    dm = SimpleNamespace(ms=[object()] * 16283, current_spectrum_num=16903)
    assert clustering.spectrum_count(dm) == 16903
    dm_legacy = SimpleNamespace(ms=[object()] * 100)
    assert clustering.spectrum_count(dm_legacy) == 100


def test_imzml_preview_uses_unified_count_and_dynamic_batch(monkeypatch, tmp_path):
    monkeypatch.delenv("UMAP_FULL_MATRIX_MB", raising=False)
    monkeypatch.setenv("MEMORY_LIMIT_MB", "4096")
    captured = {}

    class _FakeMS:
        meta = SimpleNamespace(continuous=True)
        shared_mz_list = [100.0 + i for i in range(43000)]

        def __len__(self) -> int:
            return 16283

    class _FakeDM:
        def __init__(self, filepath):
            self.filepath = filepath
            self.ms = _FakeMS()
            self.current_spectrum_num = 16903

        def load_head_data(self):
            return None

        def close(self):
            return None

    def _fake_plot_hpc_umap(dm, **kwargs):
        captured["umap_kwargs"] = kwargs

    monkeypatch.setattr(preview, "plot_hpc_umap", _fake_plot_hpc_umap)
    monkeypatch.setitem(
        sys.modules,
        "massflow.data_manager",
        SimpleNamespace(MSDataManagerImzML=_FakeDM),
    )
    monkeypatch.setitem(
        sys.modules,
        "massflow.tools.plot_ion_image",
        SimpleNamespace(
            plot_ion_image=lambda *a, **kw: None,
            plot_tic_image=lambda *a, **kw: None,
        ),
    )

    result = preview._generate_preview(tmp_path / "in.imzML", tmp_path, "feature", file_id=128)
    assert result["images"] == ["preview.jpg", "preview_2.jpg", "preview_3.jpg"]
    assert result["sampling"]["pixels"] == 16903
    assert result["sampling"]["samples"] == 3214
    assert captured["umap_kwargs"]["transform_batch_size"] == 390
    assert captured["umap_kwargs"]["umap_anchor_sample_size"] == 1024

    # 预览低于 10% 仍应生成 UMAP，实际锚点数不超过拟合行数。
    monkeypatch.setenv("UMAP_FULL_MATRIX_MB", "100")
    result = preview._generate_preview(tmp_path / "in.imzML", tmp_path, "feature", file_id=128)
    assert result["sampling"]["ratio"] < 0.1
    assert result["images"] == ["preview.jpg", "preview_2.jpg", "preview_3.jpg"]
    assert captured["umap_kwargs"]["umap_anchor_sample_size"] == result["sampling"]["samples"]
