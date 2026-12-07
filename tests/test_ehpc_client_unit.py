"""tools/ehpc_client 纯函数单测：不提交真实作业，不访问网络。"""
from types import SimpleNamespace

import pytest

import tools.ehpc_client as ehpc
from models.config_models import EhpcBaseSettings, EhpcSettings, EhpcStrategySettings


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
    base = dict(cpu_levels=[2, 4, 6, 8, 10, 12, 14, 16], memory_ratios=[1, 2, 4, 6, 8],
                cpu_price=1.0, memory_price=1.0)
    base.update(overrides)
    return EhpcBaseSettings(**base)


def _strategy(**overrides) -> EhpcStrategySettings:
    strategy = dict(input_range_gib=[0, 200], system_disk_min=100, system_disk_ratio=2.0)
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
        fallback_any_type=True,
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
        instance_types=[], fallback_any_type=True,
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

    job_id = await ehpc.submit_clustering_job(run_id=7, source_zarr_path="processed/run_7.zarr",
                                              input_bytes=5 * 2**30, matrix_bytes=3 * 2**30)

    assert job_id == "job-1"
    assert captured["task_name"] == "clustering"
    assert captured["args"] == ["--run-id", "7", "--source-zarr-path", "processed/run_7.zarr"]
    assert captured["readable"] == ["processed/run_7.zarr"]
    assert captured["writable"] == ["processed/run_7.zarr", "hpc-clustering/7"]
    # MEMORY_LIMIT_MB 由 _submit_job 按 memory 型策略算出的内存注入（memory_limit_env=True）
    assert captured["memory_limit_env"] is True
    assert captured["input_bytes"] == 5 * 2**30
    assert captured["matrix_bytes"] == 3 * 2**30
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
    monkeypatch.setattr(ehpc, "plan_resources", lambda *_: SimpleNamespace(
        cores=4, memory_gib=8, system_disk_gib=100,
        instance_types=[], fallback_any_type=True,
    ))
    monkeypatch.setattr(ehpc, "_assume_role", fake_assume_role)
    monkeypatch.setattr(ehpc, "_create_job", fake_create_job)

    await ehpc.submit_clustering_job(run_id=7, source_zarr_path="processed/run_7.zarr",
                                     input_bytes=123)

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
    """计算型：范围 0–200、最大核数 16 → 每 25 GiB 升 2 核；起步 4 核、封顶 8 核。"""

    def test_steps_and_cap(self):
        cases = {0: (4, 4), 25: (4, 4), 50: (4, 4), 50.1: (6, 6),
                 75: (6, 6), 75.1: (8, 8), 220: (8, 8)}
        for data_gib, expected in cases.items():
            assert ehpc.compute_resources(_base(), _strategy(), data_gib) == expected

    def test_range_scales_step(self):
        # 范围 0–100 → 每 12.5 GiB 一级；起步仍为 4 核
        assert ehpc.compute_resources(_base(), _strategy(input_range_gib=[0, 100]), 13) == (4, 4)
        assert ehpc.compute_resources(_base(), _strategy(input_range_gib=[0, 100]), 26) == (6, 6)

    def test_memory_uses_smallest_ratio(self):
        base = _base(memory_ratios=[8, 1, 4])  # 自动去重升序，最小值为 1
        assert ehpc.compute_resources(base, _strategy(), 30) == (4, 4)


class TestMatrixBudget:
    """镜像预算公式：floor((内存 MiB × 0.95 − 1200) / 2.8)，按完整矩阵计。"""

    def test_known_points(self):
        strategy = _strategy()
        assert ehpc.matrix_budget_mib(4, strategy) == 961
        assert ehpc.matrix_budget_mib(8, strategy) == 2350
        assert ehpc.matrix_budget_mib(128, strategy) == 44042   # 顶配 16 核 × 8 约 43 GiB 矩阵

    def test_never_negative(self):
        assert ehpc.matrix_budget_mib(0, _strategy()) == 0


class TestMemoryResources:
    """内存型：够全量采样的组合里取总价最低，同价取核多的；都不够用最大配置。"""

    def test_picks_cheapest_that_fits(self):
        base, strategy = _base(), _strategy()
        assert ehpc.memory_resources(base, strategy, 1 * 2**30) == (2, 8)
        assert ehpc.memory_resources(base, strategy, 2 * 2**30) == (2, 8)
        assert ehpc.memory_resources(base, strategy, 8 * 2**30) == (4, 32)

    def test_tie_prefers_more_cores(self):
        # 内存单价是核的 2 倍时，(2 核, 8G) 与 (6 核, 6G) 同为 18
        base = _base(cpu_price=1.0, memory_price=2.0)
        assert ehpc.memory_resources(base, _strategy(), 1500 * 2**20) == (6, 6)

    def test_beyond_budget_uses_max(self):
        assert ehpc.memory_resources(_base(), _strategy(), 100 * 2**30) == (16, 128)


class TestPlanResources:
    """按任务 type 选策略并算系统盘；内存选档用矩阵大小，盘用 zarr 大小。"""

    def test_compute_disk_is_input_plus_output(self):
        chosen = ehpc.plan_resources(_config(), _task(), 120 * 2**30)
        assert (chosen.cores, chosen.memory_gib, chosen.system_disk_gib) == (8, 8, 240)
        assert chosen.instance_types == [] and chosen.fallback_any_type is True

    def test_memory_disk_is_zarr_size(self):
        chosen = ehpc.plan_resources(_config(), _task(type="memory"), 300 * 2**30,
                                     matrix_bytes=20 * 2**30)
        # 盘 D = 150 GiB → 300；内存按 20 GiB 矩阵：64G 才够全量采样
        assert (chosen.cores, chosen.memory_gib, chosen.system_disk_gib) == (8, 64, 300)

    def test_memory_falls_back_to_zarr_estimate(self):
        # 旧载荷没有 matrix_bytes：按 zarr / 2 估算（20 GiB zarr → 10 GiB 矩阵 → 32G 内存）
        chosen = ehpc.plan_resources(_config(), _task(type="memory"), 20 * 2**30,
                                     matrix_bytes=None)
        assert (chosen.cores, chosen.memory_gib, chosen.system_disk_gib) == (4, 32, 100)

    def test_disk_floor_and_missing_input(self):
        chosen = ehpc.plan_resources(_config(), _task(), 2 * 2**30)
        assert (chosen.cores, chosen.memory_gib, chosen.system_disk_gib) == (4, 4, 100)
        assert ehpc.plan_resources(_config(), _task(), None).system_disk_gib == 100

    def test_unknown_type_raises(self):
        with pytest.raises(KeyError):
            ehpc.plan_resources(_config(), _task(type="gpu"), 2**30)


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
        instance_types=["ecs.c9a.xlarge"], fallback_any_type=True,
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
    assert resource["InstanceTypes"] == ["ecs.c9a.xlarge"]
