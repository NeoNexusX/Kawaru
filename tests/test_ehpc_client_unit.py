"""tools/ehpc_client 纯函数单测：不提交真实作业，不访问网络。"""
from types import SimpleNamespace

import pytest

import tools.ehpc_client as ehpc
from models.config_models import EhpcBaseSettings, EhpcSettings, EhpcStrategySettings, OSSSettings


def _task(**overrides):
    base = dict(
        type="compute",
        command=["python", "/app/algorithm_processing.py"],
        results_prefix="hpc-algorithm",
        callback_env="ALGORITHM_FC_CALLBACK_URL",
        callback_path="/callback/algorithm_callback",
    )
    base.update(overrides)
    return SimpleNamespace(**base)


def _base(**overrides) -> EhpcBaseSettings:
    base = dict(cpu_levels=[2, 4, 8, 12, 16], memory_ratios=[1, 2, 4, 8],
                cpu_price=1.0, memory_price=1.0)
    base.update(overrides)
    return EhpcBaseSettings(**base)


def _strategy(**overrides) -> EhpcStrategySettings:
    strategy = dict(input_range_gib=[0, 200], system_disk_min=100, system_disk_ratio=[2.0, 6.0])
    strategy.update(overrides)
    return EhpcStrategySettings(**strategy)


def _config(**overrides):
    base = dict(
        image="crpi-test.cn-hangzhou.personal.cr.aliyuncs.com/kawaru/sxo@sha256:abc",
        private_registry=False,
        region="cn-hangzhou",
        callback_enabled=False,
        callback_base_url=None,
        vswitch_id="vsw-1",
        security_group_id="sg-1",
        enable_external_ip=True,
        base=_base(),
        strategies={"compute": _strategy(), "memory": _strategy(input_range_gib=[0, 40])},
        tasks={"algorithm": _task()},
    )
    base.update(overrides)
    return SimpleNamespace(**base)


def _build(config=None, task=None, args=None, extra_env=None, task_name="algorithm"):
    # _build_request 接收的是算好的 resources（plan_resources 的返回形态）
    resources = SimpleNamespace(
        cores=4, memory_gib=8, system_disk_gib=100,
    )
    return ehpc._build_request(
        config or _config(), task_name, task or _task(), resources=resources, target_id=7,
        args=args if args is not None else ["--run-id", "7", "--imzml-path", "origin/a.imzML"],
        extra_env=extra_env,
        credentials={"AccessKeyId": "STS.x", "AccessKeySecret": "s", "SecurityToken": "t" * 300},
    )


def test_build_request_basics(monkeypatch):
    monkeypatch.setattr(ehpc, "OSS_BUCKET_NAME", "bucket")
    monkeypatch.setattr(ehpc, "OSS_INTERNAL_ENDPOINT", "https://oss-internal")

    request = _build()

    container = request["Tasks"][0]["TaskSpec"]["TaskExecutor"][0]["Container"]
    assert request["JobName"] == "algorithm-7"
    assert request["Tasks"][0]["TaskName"] == "algorithm"
    assert container["Command"] == ["python", "/app/algorithm_processing.py"]
    env = {item["Name"]: item["Value"] for item in container["EnvironmentVars"]}
    assert env["OSS_RESULTS_PREFIX"] == "hpc-algorithm"
    assert "OSS_TOKEN_0" in env and "OSS_TOKEN_1" in env
    assert "ALGORITHM_FC_CALLBACK_URL" not in env
    assert request["DeploymentPolicy"]["Network"] == {
        "Vswitch": ["vsw-1"], "EnableExternalIpAddress": True,
    }
    assert "InstanceTypes" not in request["Tasks"][0]["TaskSpec"]["Resource"]


def test_job_name_replaces_underscores(monkeypatch):
    """INSTANT JobName 不收下划线，raw_convert 须转为 raw-convert（TaskName 不变）。"""
    monkeypatch.setattr(ehpc, "OSS_BUCKET_NAME", "bucket")
    monkeypatch.setattr(ehpc, "OSS_INTERNAL_ENDPOINT", "https://oss-internal")

    request = _build(task_name="raw_convert")

    assert request["JobName"] == "raw-convert-7"
    # TaskName/描述保留内部任务名：回调与配置键依赖它
    assert request["Tasks"][0]["TaskName"] == "raw_convert"
    assert request["JobDescription"] == "Kawaru raw_convert run 7"


def test_algorithm_args_limits():
    assert len(ehpc._algorithm_args(7, "origin/a.imzML", "{}", "processed/r.zarr", None)) == 8
    args = ehpc._algorithm_args(7, "origin/a.imzML", "{}", "processed/r.zarr", {"filename": "a"})
    assert len(args) == ehpc.MAX_ARGS
    assert args[-2] == "--metadata-json"


def test_create_job_round_trip(monkeypatch):
    """真实 SDK from_map/to_map round-trip 必须严格相等。

    _create_job 以严格相等作绊线；SDK 浮动约束（>=4.1.0）且单测不在 CI：
    uv lock --upgrade 后须本地跑本测试，不等则人工核对差异，
    再决定放宽绊线或适配新版本。
    """
    monkeypatch.setattr(ehpc, "OSS_BUCKET_NAME", "bucket")
    monkeypatch.setattr(ehpc, "OSS_INTERNAL_ENDPOINT", "https://oss-internal")
    from alibabacloud_ehpcinstant20230701.models import CreateJobRequest

    request = _build()
    model = CreateJobRequest().from_map(request)
    model.validate()
    assert model.to_map() == request


def test_extra_env_is_merged():
    container = _build(extra_env={"MEMORY_LIMIT_MB": "8192"})["Tasks"][0]["TaskSpec"]["TaskExecutor"][0]["Container"]
    env = {item["Name"]: item["Value"] for item in container["EnvironmentVars"]}
    assert env["MEMORY_LIMIT_MB"] == "8192"


def test_callback_uses_task_env_and_path(monkeypatch):
    monkeypatch.setenv("FC_CALLBACK_TOKEN", "tok")
    task = _task(
        type="memory",
        results_prefix="hpc-clustering",
        callback_env="CLUSTERING_FC_CALLBACK_URL",
        callback_path="/callback/clustering_callback",
    )
    container = _build(
        config=_config(callback_enabled=True, callback_base_url="http://backend:8000"),
        task=task,
    )["Tasks"][0]["TaskSpec"]["TaskExecutor"][0]["Container"]
    env = {item["Name"]: item["Value"] for item in container["EnvironmentVars"]}
    assert env["CLUSTERING_FC_CALLBACK_URL"] == "http://backend:8000/callback/clustering_callback"
    assert env["CALLBACK_TOKEN"] == "tok"
    assert env["OSS_RESULTS_PREFIX"] == "hpc-clustering"


def test_task_config_requires_algorithm():
    with pytest.raises(ValueError, match="ehpc.tasks.algorithm"):
        ehpc._task_config(_config(tasks={}), "algorithm")


def test_session_policy_scope():
    policy = ehpc._session_policy("bucket", ["origin/org_1"], ["processed/run_7.zarr"])
    statements = {tuple(item["Action"]): item for item in policy["Statement"]}

    assert statements[("oss:GetObject",)]["Resource"] == [
        "acs:oss:*:*:bucket/origin/org_1/*",
    ]
    assert statements[("oss:PutObject", "oss:DeleteObject")]["Resource"] == [
        "acs:oss:*:*:bucket/processed/run_7.zarr/*",
    ]


async def test_submit_clustering_job_contract(monkeypatch):
    """clustering 的参数、读写范围与内存变量符合镜像契约。"""
    captured = {}

    async def fake_submit(config, task_name, **kwargs):
        captured.update(task_name=task_name, **kwargs)
        return "job-1"

    clustering_task = _task(
        type="memory",
        command=["python", "/app/clustering_umap_kmeans.py"],
        results_prefix="hpc-clustering",
        callback_env="CLUSTERING_FC_CALLBACK_URL",
        callback_path="/callback/clustering_callback",
    )
    monkeypatch.setattr(ehpc, "_settings",
                        lambda: _config(tasks={"clustering": clustering_task}))
    monkeypatch.setattr(ehpc, "_submit_job", fake_submit)

    job_id = await ehpc.submit_clustering_job(
        run_id=7, source_zarr_path="processed/run_7.zarr",
        input_bytes=5 * 2**30, spectrum_count=10, feature_count=20,
    )

    assert job_id == "job-1"
    assert captured["task_name"] == "clustering"
    assert captured["args"] == ["--run-id", "7", "--source-zarr-path", "processed/run_7.zarr"]
    assert captured["readable"] == ["processed/run_7.zarr"]
    assert captured["writable"] == ["processed/run_7.zarr", "hpc-clustering/7"]
    # MEMORY_LIMIT_MB 由 _submit_job 按 memory 型策略算出的内存注入（memory_limit_env=True）
    assert captured["memory_limit_env"] is True
    assert captured["input_bytes"] == 5 * 2**30
    assert captured["spectrum_count"] == 10
    assert captured["feature_count"] == 20
    assert captured.get("extra_env") is None


async def test_env_excludes_input_size_bytes(monkeypatch):
    """INPUT_SIZE_BYTES 已按最新镜像说明移除；聚类只额外注入 MEMORY_LIMIT_MB。"""
    captured = {}

    async def fake_assume_role(*_args, **_kwargs):
        return {"AccessKeyId": "STS.x", "AccessKeySecret": "s", "SecurityToken": "t"}

    def fake_create_job(_region, request):
        captured.update(request)
        return "job-1"

    clustering_task = _task(
        type="memory",
        command=["python", "/app/clustering_umap_kmeans.py"],
        results_prefix="hpc-clustering",
        callback_env="CLUSTERING_FC_CALLBACK_URL",
        callback_path="/callback/clustering_callback",
    )
    monkeypatch.setattr(ehpc, "OSS_BUCKET_NAME", "bucket")
    monkeypatch.setattr(ehpc, "OSS_INTERNAL_ENDPOINT", "https://oss-internal")
    monkeypatch.setattr(ehpc, "_settings",
                        lambda: _config(tasks={"clustering": clustering_task},
                                        sts_duration_seconds=3600))
    monkeypatch.setattr(ehpc, "plan_resources", lambda *_args, **_kwargs: SimpleNamespace(
        cores=4, memory_gib=8, system_disk_gib=100,
    ))
    monkeypatch.setattr(ehpc, "_assume_role", fake_assume_role)
    monkeypatch.setattr(ehpc, "_create_job", fake_create_job)

    await ehpc.submit_clustering_job(
        run_id=7, source_zarr_path="processed/run_7.zarr",
        input_bytes=123, spectrum_count=10, feature_count=20,
    )

    container = captured["Tasks"][0]["TaskSpec"]["TaskExecutor"][0]["Container"]
    env = {item["Name"]: item["Value"] for item in container["EnvironmentVars"]}
    assert "INPUT_SIZE_BYTES" not in env
    assert env["MEMORY_LIMIT_MB"] == "8192"


async def test_preview_feature_injects_memory_limit(monkeypatch):
    """feature 模式也跑 UMAP：按最新镜像说明传 MEMORY_LIMIT_MB；tic 不传。"""
    captured = {}

    async def fake_submit(config, task_name, **kwargs):
        captured.update(kwargs)
        return "job-1"

    preview_task = SimpleNamespace(
        type="compute",
        command=["python", "/app/imzml_preview.py"],
        results_prefix="hpc-preview",
        callbacks={
            "feature": SimpleNamespace(env="FEATURE_FC_CALLBACK_URL",
                                       path="/callback/umap_callback"),
            "tic": SimpleNamespace(env="TIC_FC_CALLBACK_URL", path="/callback/tic_callback"),
        },
    )
    monkeypatch.setattr(ehpc, "_settings", lambda: _config(tasks={"preview": preview_task}))
    monkeypatch.setattr(ehpc, "_submit_job", fake_submit)

    for mode, expected in (("feature", True), ("tic", False)):
        await ehpc.submit_preview_job(file_id=9, imzml_path="origin/a.imzML",
                                      image_dest="images/pub/", mode=mode)
        assert captured["memory_limit_env"] is expected


class TestComputeResources:
    """计算型：每 25 GiB 升一档，档位取 cpu_levels[1:] → 4/8/12/16 核。"""

    def test_tiers_and_cap(self):
        # 4/8/12/16 核分别覆盖 ≤25 / 25–50 / 50–75 / >75 GiB
        cases = {0: (4, 4), 25: (4, 4), 25.1: (8, 8), 50: (8, 8),
                 50.1: (12, 12), 75: (12, 12), 75.1: (16, 16), 220: (16, 16)}
        for data_gib, expected in cases.items():
            assert ehpc.compute_resources(_base(), _strategy(), data_gib) == expected

    def test_range_scales_step(self):
        # 范围 0–100 → 每 12.5 GiB 一级：13 GiB 到第二档，26 GiB 到第三档
        strategy = _strategy(input_range_gib=[0, 100])
        assert ehpc.compute_resources(_base(), strategy, 13) == (8, 8)
        assert ehpc.compute_resources(_base(), strategy, 26) == (12, 12)

    def test_memory_uses_smallest_ratio(self):
        base = _base(memory_ratios=[8, 1, 4])  # 自动去重升序，最小值为 1
        assert ehpc.compute_resources(base, _strategy(), 30) == (8, 8)


class TestPeakFullMib:
    """镜像全量拟合峰值模型（N/F/R 估算）。"""

    def test_128gib_doc_table_limits(self):
        # 128 GiB 全量上限：F=43000, N=292296 约 47,946 MiB 矩阵，Peak 命中 0.95×R
        peak = ehpc.peak_full_mib(292296, 43000, 128 * 1024, _strategy().umap_peak_model)
        assert peak == pytest.approx(124518.36, abs=0.1)
        assert peak <= 0.95 * 128 * 1024
        assert ehpc.peak_full_mib(292296, 43000, 64 * 1024, _strategy().umap_peak_model) > 0.95 * 64 * 1024

    def test_e_sq8_only_for_feature_range(self):
        # F=512 启用 E_sq8；F=511 不启用，峰值更小
        in_range = ehpc.peak_full_mib(100000, 512, 8 * 1024, _strategy().umap_peak_model)
        out_range = ehpc.peak_full_mib(100000, 511, 8 * 1024, _strategy().umap_peak_model)
        assert in_range > out_range

    def test_model_constants_come_from_config(self):
        model = _strategy().umap_peak_model.model_copy(update={"nn_matrix_coeff": 1.0})
        assert ehpc.peak_full_mib(292296, 43000, 128 * 1024, model) < 124518.36


class TestMemoryResources:
    """内存型：够全量拟合的组合里取总价最低，同价取核多的；都不够用最大配置。"""

    def test_picks_cheapest_that_fits(self):
        base, strategy = _base(), _strategy()
        assert ehpc.memory_resources(base, strategy, 10, 20) == (2, 2)
        assert ehpc.memory_resources(base, strategy, 10000, 10000) == (2, 4)
        assert ehpc.memory_resources(base, strategy, 100000, 10000) == (2, 16)

    def test_tie_prefers_more_cores(self):
        # 生产网格下不会出现同价并列；用合成网格验证同价分支（内存单价是核的 2 倍）：
        # (2 核, 4 倍比 → 8G) 与 (6 核, 1 倍比 → 6G) 同为 18
        base = _base(cpu_levels=[2, 6], memory_ratios=[1, 4], cpu_price=1.0, memory_price=2.0)
        assert ehpc.memory_resources(base, _strategy(), 50000, 3000) == (6, 6)

    def test_beyond_budget_uses_max(self):
        assert ehpc.memory_resources(_base(), _strategy(), 1000000, 43000) == (16, 128)


class TestPlanResources:
    """按任务 type 选策略并算系统盘；内存选档用 N/F，盘用 zarr 大小。"""

    def test_compute_disk_is_input_plus_output(self):
        chosen = ehpc.plan_resources(_config(), _task(), 120 * 2**30)
        assert (chosen.cores, chosen.memory_gib, chosen.system_disk_gib) == (16, 16, 240)

    def test_memory_disk_is_zarr_size(self):
        chosen = ehpc.plan_resources(
            _config(), _task(type="memory"), 300 * 2**30,
            spectrum_count=10, feature_count=20,
        )
        # D = zarr 300 / zarr_per_matrix 2 = 150；盘 = 2 × 150 = 300；内存按小 N/F 取最低档
        assert (chosen.cores, chosen.memory_gib, chosen.system_disk_gib) == (2, 2, 300)

    def test_memory_disk_uses_zarr_per_matrix(self):
        strategy = _strategy(zarr_per_matrix=4)
        chosen = ehpc.plan_resources(
            _config(strategies={"compute": _strategy(), "memory": strategy}),
            _task(type="memory"), 300 * 2**30,
            spectrum_count=10, feature_count=20,
        )
        # D = 300 / 4 = 75；盘 = 2 × 75 = 150
        assert chosen.system_disk_gib == 150

    def test_memory_requires_matrix_shape(self):
        with pytest.raises(ValueError, match="spectrum_count / feature_count"):
            ehpc.plan_resources(_config(), _task(type="memory"), 20 * 2**30)

    def test_disk_floor_and_missing_input(self):
        chosen = ehpc.plan_resources(_config(), _task(), 2 * 2**30)
        assert (chosen.cores, chosen.memory_gib, chosen.system_disk_gib) == (4, 4, 100)
        assert ehpc.plan_resources(_config(), _task(), None).system_disk_gib == 100

    def test_disk_ratio_index_selects_multiplier(self):
        # 60 GiB 输入：默认倍率 2 → 120 GiB；ion_image_zarr 倍率 6 → 360 GiB
        assert ehpc.plan_resources(_config(), _task(), 60 * 2**30).system_disk_gib == 120
        chosen = ehpc.plan_resources(_config(), _task(), 60 * 2**30, disk_ratio_index=1)
        assert (chosen.cores, chosen.memory_gib, chosen.system_disk_gib) == (12, 12, 360)

    def test_unknown_type_raises(self):
        with pytest.raises(KeyError):
            ehpc.plan_resources(_config(), _task(type="gpu"), 2**30)


async def test_raw_convert_continuous_uses_second_disk_ratio(monkeypatch):
    """直转仅 continuous 使用 system_disk_ratio[1]，其余模式用默认 [0]。"""
    captured = {}

    async def fake_submit(config, task_name, **kwargs):
        captured.update(kwargs)
        return "job-1"

    raw_task = _task(command=["python", "/app/imz_to_zarr.py"], results_prefix="hpc-imz-to-zarr")
    monkeypatch.setattr(ehpc, "_settings", lambda: _config(tasks={"raw_convert": raw_task}))
    monkeypatch.setattr(ehpc, "_submit_job", fake_submit)

    common = dict(run_id=7, imzml_path="origin/a.imzML", ibd_path="origin/a.ibd",
                  output_path="processed/run_7.zarr")
    await ehpc.submit_raw_convert_job(**common, storage_mode="continuous")
    assert captured["disk_ratio_index"] == ehpc.CONTINUOUS_DISK_RATIO_INDEX
    await ehpc.submit_raw_convert_job(**common, storage_mode="processed")
    assert captured["disk_ratio_index"] == ehpc.DEFAULT_DISK_RATIO_INDEX


class TestAlgorithmDiskRatio:
    """预处理两种情况输出 ion_image_zarr、使用 system_disk_ratio[1]：
    1. continuous 输入未做 peak_pick；2. 任意输入做了 peak_align。其余用默认 [0]。"""

    def test_continuous_without_peak_pick_uses_second_ratio(self):
        config = '{"baseline_correction":{"method":"snip_numba"},"noise_reduction":{}}'
        assert ehpc._algorithm_disk_ratio_index(config, "continuous") == ehpc.CONTINUOUS_DISK_RATIO_INDEX

    def test_continuous_with_peak_pick_uses_default(self):
        config = '{"peak_pick":{},"baseline_correction":{}}'
        assert ehpc._algorithm_disk_ratio_index(config, "continuous") == ehpc.DEFAULT_DISK_RATIO_INDEX

    def test_peak_align_uses_second_ratio_for_any_input(self):
        config = '{"peak_align":{"units":"ppm"}}'
        assert ehpc._algorithm_disk_ratio_index(config, "continuous") == ehpc.CONTINUOUS_DISK_RATIO_INDEX
        assert ehpc._algorithm_disk_ratio_index(config, "processed") == ehpc.CONTINUOUS_DISK_RATIO_INDEX
        # peak_pick + peak_align 也按 peak_align 走 index 1
        with_pick = '{"peak_pick":{},"peak_align":{"units":"ppm"}}'
        assert ehpc._algorithm_disk_ratio_index(with_pick, "continuous") == ehpc.CONTINUOUS_DISK_RATIO_INDEX
        assert ehpc._algorithm_disk_ratio_index(with_pick, "processed") == ehpc.CONTINUOUS_DISK_RATIO_INDEX

    def test_processed_without_peak_align_uses_default(self):
        config = '{"peak_pick":{},"baseline_correction":{}}'
        assert ehpc._algorithm_disk_ratio_index(config, "processed") == ehpc.DEFAULT_DISK_RATIO_INDEX

    def test_null_fields_are_treated_as_disabled(self):
        assert ehpc._algorithm_disk_ratio_index(
            '{"peak_pick":null,"peak_align":null}', "continuous") == ehpc.CONTINUOUS_DISK_RATIO_INDEX
        assert ehpc._algorithm_disk_ratio_index("{}", "processed") == ehpc.DEFAULT_DISK_RATIO_INDEX


async def test_submit_algorithm_job_passes_disk_ratio_index(monkeypatch):
    captured = {}

    async def fake_submit(config, task_name, **kwargs):
        captured.update(kwargs)
        return "job-1"

    monkeypatch.setattr(ehpc, "_settings", lambda: _config())
    monkeypatch.setattr(ehpc, "_submit_job", fake_submit)

    common = dict(run_id=7, imzml_path="origin/a.imzML", output_path="processed/run_7.zarr")
    await ehpc.submit_algorithm_job(**common, config_json='{"baseline_correction":{}}',
                                    storage_mode="continuous")
    assert captured["disk_ratio_index"] == ehpc.CONTINUOUS_DISK_RATIO_INDEX
    await ehpc.submit_algorithm_job(**common, config_json='{"peak_pick":{}}',
                                    storage_mode="continuous")
    assert captured["disk_ratio_index"] == ehpc.DEFAULT_DISK_RATIO_INDEX


class TestUploadStsExpireLimit:
    """上传 STS 有效期上限 12 小时（720 分钟）。"""

    def test_accepts_720_minutes(self):
        config = OSSSettings(oss_upload_sts_token_expire_minutes=720,
                             oss_internal_endpoint="https://oss-internal")
        assert config.oss_upload_sts_token_expire_minutes == 720

    def test_rejects_over_12_hours(self):
        with pytest.raises(Exception, match="oss_upload_sts_token_expire_minutes"):
            OSSSettings(oss_upload_sts_token_expire_minutes=721,
                        oss_internal_endpoint="https://oss-internal")


class TestResourceModels:
    """配置模型启动即校验，不等 Worker 提交任务时才报错。"""

    def test_strategy_range_must_be_ordered(self):
        with pytest.raises(Exception, match="input_range_gib"):
            EhpcStrategySettings(input_range_gib=[10, 0])

    def test_base_dedupes_and_sorts(self):
        base = EhpcBaseSettings(cpu_levels=[8, 2, 2, 4], memory_ratios=[4, 1])
        assert base.cpu_levels == [2, 4, 8] and base.memory_ratios == [1, 4]
        with pytest.raises(Exception, match="positive"):
            EhpcBaseSettings(cpu_levels=[2, 0], memory_ratios=[1])

    @staticmethod
    def _ehpc_settings(strategies) -> EhpcSettings:
        scripts = {"raw_convert": "imz_to_zarr.py", "preview": "imzml_preview.py",
                   "algorithm": "algorithm_processing.py", "clustering": "clustering_umap_kmeans.py"}
        callbacks = {"raw_convert": "algorithm_callback", "algorithm": "algorithm_callback",
                     "clustering": "clustering_callback"}
        tasks = {}
        for name, script in scripts.items():
            task = {"type": "memory" if name == "clustering" else "compute",
                    "command": ["python", f"/app/{script}"], "results_prefix": f"hpc-{name}"}
            if name == "preview":
                task["callbacks"] = {
                    "feature": {"env": "FEATURE_FC_CALLBACK_URL", "path": "/callback/umap_callback"},
                    "tic": {"env": "TIC_FC_CALLBACK_URL", "path": "/callback/tic_callback"},
                }
            else:
                task["callback_env"] = f"{name.upper()}_FC_CALLBACK_URL"
                task["callback_path"] = f"/callback/{callbacks[name]}"
            tasks[name] = task
        return EhpcSettings(region="cn-hangzhou", image="img", vswitch_id="vsw-1",
                            security_group_id="sg-1", base=_base(), strategies=strategies, tasks=tasks)

    def test_task_type_needs_strategy(self):
        with pytest.raises(Exception, match="ehpc.tasks.clustering.type"):
            self._ehpc_settings({"compute": _strategy()})
        settings = self._ehpc_settings(
            {"compute": _strategy(), "memory": _strategy(input_range_gib=[0, 40])})
        assert settings.strategies["memory"].input_range_gib == (0, 40)


def test_build_request_uses_chosen_resources():
    """_build_request 用传入的 resources（算好的结果），不是配置里的固定值。"""
    chosen = SimpleNamespace(
        cores=4, memory_gib=4, system_disk_gib=40,
    )
    request = ehpc._build_request(
        _config(), "algorithm", _task(), resources=chosen, target_id=7,
        args=["--run-id", "7", "--imzml-path", "origin/a.imzML"],
        extra_env=None,
        credentials={"AccessKeyId": "STS.x", "AccessKeySecret": "s", "SecurityToken": "t"},
    )
    resource = request["Tasks"][0]["TaskSpec"]["Resource"]
    assert resource["Cores"] == 4 and resource["Memory"] == 4
    assert resource["Disks"] == [{"Type": "System", "Size": 40}]
    assert "InstanceTypes" not in resource
