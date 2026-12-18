from typing import Literal, get_args

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from models.task_models import ComputeTaskParams, PreviewMode


class ServerSettings(BaseModel):
    """服务器配置模型"""
    model_config = ConfigDict(extra="forbid")
    name: str = "SpatialXomics"  # 项目名，用于邮件文案等对外展示
    port: int
    host: str
    # 对外 API 公网前缀，用于拼接中转下载 URL（如 https://api.example.com）；
    # 未配置时回退用请求的 request.base_url 推导（要求反向代理透传 Host）
    public_base_url: str | None = None


class TokenSettings(BaseModel):
    """令牌配置模型"""
    model_config = ConfigDict(extra="forbid")
    token_expire_minutes: int
    login_expire_minutes: int
    algorithm: str


class DatabaseSettings(BaseModel):
    """数据库配置模型"""
    model_config = ConfigDict(extra="forbid")
    db_username: str
    db_name: str
    db_type: str
    pool_size: int
    pool_recycle: int
    max_overflow: int
    echo_pool: bool
    host: str
    port: int


class RedisSettings(BaseModel):
    """Redis服务器配置模型"""
    model_config = ConfigDict(extra="forbid")
    username: str
    host: str
    port: int
    max_connection: int
    default_db_index: int
    celery_broker_db_index: int
    celery_backend_db_index: int
    celery_redbeat_db_index: int


class CelerySettings(BaseModel):
    """Celery配置模型"""
    model_config = ConfigDict(extra="forbid")
    enable_embedded_celery: bool = True
    worker_concurrency: int
    worker_log_level: str
    worker_log_file: str
    worker_disable_rate_limits: bool
    worker_pool: str


class EmailSettings(BaseModel):
    """邮件配置模型"""
    model_config = ConfigDict(extra="forbid")
    # Support for SMTP
    smtp_port: int
    smtp_username: str
    smtp_from_email: str
    smtp_server: str
    reset_password_max_attempts: int = Field(
        default=5,
        ge=1,
        description="单个邮箱验证码（注册/改邮箱/重置密码）允许的最大校验失败次数，超过则作废该验证码以防暴力破解",
    )
    email_send_cooldown_seconds: int = Field(
        default=60,
        ge=1,
        description="同一邮箱两次发送验证码邮件之间的最小间隔（秒），不区分用途，防邮件轰炸",
    )
    # 管理员告警邮件额度闸（background/api_background.send_smtp_email_task 内生效，只作用于
    # category=alert 的邮件）：告警与验证码共用同一 SMTP 账号，服务商按账号限流，告警洪峰
    # （FC 端点挂掉、OSS 批量删除失败等）会把验证码邮件挤掉，所以告警要有全局上限。
    alert_max_per_window: int = Field(
        default=10,
        ge=1,
        description="管理员告警邮件在额度窗口内最多发送的封数，超出直接丢弃（只记 WARN 日志）",
    )
    alert_budget_window_seconds: int = Field(
        default=3600,
        ge=1,
        description="管理员告警邮件的额度窗口（秒）",
    )


class StorageSettings(BaseModel):
    """文件存储配置模型"""
    model_config = ConfigDict(extra="forbid")
    allowed_storage_types: list[Literal["oss"]] = Field(min_length=1)
    allowed_file_types: list[str]
    allowed_experiment_types: list[str]
    max_path_length: int
    max_filename_length: int
    max_file_type_length: int
    cleanup_preflights_interval_minutes: int
    cleanup_download_zip_interval_minutes: int
    cleanup_failed_experiments_interval_minutes: int
    preflight_ttl_minutes: int = Field(description="预检记录 TTL 下限（分钟）；与带宽公式计算值取较大者")
    max_file_size_gb: int | None = Field(default=None, gt=0, description="允许的最大单文件大小（GB），用于预检校验和 TTL 公式；不配置则不启用")
    min_upload_bandwidth_mbps: float | None = Field(default=None, gt=0, description="最低上传带宽假设（Mbps，运营下限），用于 TTL 公式；不配置则不启用公式")
    upload_ttl_safety_factor: float = Field(default=1.5, gt=0, description="预检 TTL 安全余量系数（乘式），随上传耗时等比放大")
    download_zip_ttl_minutes: int
    signed_url_ttl_minutes: int = Field(
        ge=6,
        description="中转下载 token 有效期（分钟），必须 >= 6，以保证 Redis 缓存比 token 早 5 分钟过期",
    )
    failed_experiment_ttl_minutes: int
    stale_process_run_timeout_minutes: int = Field(default=60, description="算法/转换 run 超过此时间无回调则标记失败")
    stale_clustering_run_timeout_minutes: int = Field(default=120, description="聚类 run 超过此时间无回调则标记失败")
    cleanup_stale_process_runs_interval_minutes: int = Field(default=15, description="清理僵尸 process_run 的定时间隔")
    # 删除兜底：DELETING / DELETE_FAILED 行停留超过该时长才算「卡住」，才允许重投
    stale_deletion_timeout_minutes: int = Field(default=30, ge=1, description="删除行停留超时阈值（分钟）：超过才允许兜底任务重投，避免和正在跑的 worker 抢")
    retry_file_deletions_interval_minutes: int = Field(default=15, ge=1, description="文件删除兜底重投任务（retry_stale_file_deletions）的扫描间隔（分钟）")
    retry_run_deletions_interval_minutes: int = Field(default=15, ge=1, description="run 删除兜底重投任务（retry_stale_run_deletions）的扫描间隔（分钟）")


class OSSSettings(BaseModel):
    """OSS配置模型"""
    model_config = ConfigDict(extra="forbid")
    region_id: str | None  = None
    bucket_name: str | None = None
    # 上限需与阿里云 RAM 角色「最大会话时长」设置对齐（AssumeRole 不能超过该值）
    # 上传：最大 720 分钟 = 12 小时（RAM 角色最大会话时长上限 12 小时）
    oss_upload_sts_token_expire_minutes: int | None = Field(default=None, ge=15, le=720)
    oss_zip_storage_root: str | None = None
    oss_origin_storage_root: str | None = None
    oss_processed_storage_root: str | None = Field(default=None, description="OSS算法处理结果存储根目录")
    oss_si_db_key: str | None = Field(
        default=None,
        description="SI 注释库 CSV 的完整 OSS key（如 static/si_db/2026-10/SI_DB.csv）；未配置时浏览可用、下载端点报未就绪",
    )
    oss_default_timeout_seconds: int | None = Field(default=20, ge=5, description="默认超时时间，单位秒")
    oss_delete_object_timeout_seconds: int | None = Field(default=30, ge=5, description="OSS 删除单个对象轮询超时时间，单位秒")
    oss_delete_prefix_timeout_seconds: int | None = Field(default=300, ge=5, description="OSS 删除目录前缀轮询超时时间，单位秒")
    # OSS 内网 endpoint，两处消费：中转下载 relay（服务器与 OSS 同地域时 OSS→服务器免流）
    # 与 E-HPC 作业容器的 OSS_ENDPOINT_URL（INSTANT 计算节点经内网访问 OSS）。
    # ehpc 段必填后此键随之必填（启动即校验）。
    oss_internal_endpoint: str = Field(min_length=1, description="OSS 内网 endpoint（中转下载与 E-HPC 容器访问共用，如 https://oss-cn-hangzhou-internal.aliyuncs.com）")
    relay_max_concurrency: int = Field(default=5, ge=1, description="中转下载最大并发数（保护服务器带宽）")
    relay_acquire_timeout_seconds: float = Field(default=10, gt=0, description="中转下载排队等待上限（秒），超时返回 429")
    relay_idle_timeout_seconds: float = Field(default=30, gt=0, description="中转下载空闲超时（秒）：客户端 X 秒不消费数据则中断传输")
    oss_cdn_domain: str | None = Field(
        default=None,
        description=(
            "RAW 下载与 zarr 读取共用的 CDN 域名（带 https://，如 https://cdn.neonexus.top），"
            "测试服与正式服各配各的；缺少配置时这两个接口返回 503"
        ),
    )


class UserSettings(BaseModel):
    """用户信息配置模型"""
    model_config = ConfigDict(extra="forbid")
    allowed_position_types: list[str]
    max_identity_length: int
    max_username_length: int
    max_useremail_length: int
    max_institution_length: int
    max_position_length: int
    max_research_field_length: int
    max_region_length: int
    max_orcid_length: int
    max_homepage_length: int
    cleanup_deleted_users_interval_minutes: int = Field(
        default=10, ge=1,
        description="已删除用户收敛任务（cleanup_deleted_users）的扫描间隔（分钟）：名下资源清完后物理删 user 行",
    )


class SampleInfoSettings(BaseModel):
    """样品信息配置模型"""
    model_config = ConfigDict(extra="forbid")
    max_experiment_name_length: int
    max_experiment_type_length: int
    max_instrument_types_length: int
    max_organism_length: int
    max_organism_part_length: int
    max_condition_length: int
    max_sample_growth_conditions_length: int
    max_sample_stabilization_length: int
    max_tissue_modification_length: int
    max_maldi_matrix_length: int
    max_maldi_matrix_application_length: int
    max_solvent_length: int
    max_polarity_length: int
    max_ionisation_source_length: int
    max_analyzer_length: int


# Initial admin user's information 初始管理员信息
class AdminInfo(BaseModel):
    """初始管理员信息配置模型"""
    model_config = ConfigDict(extra="forbid")
    username: str
    institution: str
    position: str
    research_field: str
    region: str
    orcid: str
    homepage: str
    email: str
    max_total_file_size: int
    max_file_count: int
    max_processing_count: int
    max_download_count: int


class CORSSettings(BaseModel):
    """CORS 配置模型"""
    model_config = ConfigDict(extra="forbid")
    allow_origins: list[str]
    allow_credentials: bool
    allow_methods: list[str]
    allow_headers: list[str]
    expose_headers: list[str]


EhpcTaskType = Literal["compute", "memory"]


class EhpcBaseSettings(BaseModel):
    """两类资源策略共用的候选网格与单价（ehpc.base）。

    候选资源 = (核数, 核数 × 内存比)，核数取 cpu_levels、内存比取 memory_ratios；
    单价用于内存型策略按总价挑最便宜的组合。计算型从 cpu_levels 第二档起
    按输入范围升级（当前 4/8/12/16），只用 memory_ratios 的最小值。
    """
    model_config = ConfigDict(extra="forbid")
    cpu_levels: list[int] = Field(min_length=1, description="候选核数，自动去重升序")
    memory_ratios: list[int] = Field(min_length=1, description="内存 = 核数 × 比例（GiB/核）的候选比例，自动去重升序；只填统一算力存在的比例（当前 1/2/4/8）")
    cpu_price: float = Field(default=1.0, ge=0, description="每核单价，与 memory_price 同单位；两者相等即按「核 + 内存总量」最小选")
    memory_price: float = Field(default=1.0, ge=0, description="每 GiB 内存单价")

    @field_validator("cpu_levels", "memory_ratios")
    @classmethod
    def _positive_sorted_unique(cls, value: list[int]) -> list[int]:
        if any(item < 1 for item in value):
            raise ValueError("cpu_levels / memory_ratios must be positive integers")
        return sorted(set(value))


class UmapPeakAnchorRowsSettings(BaseModel):
    """UMAP 全量拟合峰值模型：候选内存档 → 锚点子矩阵行数分档。"""
    model_config = ConfigDict(extra="forbid")
    max_memory_mib: float | None = Field(
        default=None, gt=0,
        description="候选内存档 R 的上界（MiB，含）；None 表示兜底档",
    )
    rows: int = Field(gt=0, description="该内存档使用的锚点子矩阵行数 A")


class UmapPeakModelSettings(BaseModel):
    """内存型 Zarr UMAP 全量拟合峰值模型常量（与镜像版本同步）。"""
    model_config = ConfigDict(extra="forbid")
    base_overhead_mib: float = Field(default=1400, ge=0, description="P_NN / P_anc 共同的基础内存开销（MiB）")
    nn_spectra_coeff: float = Field(default=3, ge=0, description="P_NN 中 N/1024 项的系数")
    nn_matrix_coeff: float = Field(default=2.05, ge=0, description="P_NN 中矩阵大小（MiB）项的系数")
    anc_spectra_coeff: float = Field(default=1, ge=0, description="P_anc 中 N/1024 项的系数")
    anc_matrix_coeff: float = Field(default=1.05, ge=0, description="P_anc 中矩阵大小（MiB）项的系数")
    anchor_rows_by_memory: list[UmapPeakAnchorRowsSettings] = Field(
        default_factory=lambda: [
            UmapPeakAnchorRowsSettings(max_memory_mib=4096, rows=1024),
            UmapPeakAnchorRowsSettings(max_memory_mib=8192, rows=2048),
            UmapPeakAnchorRowsSettings(rows=4096),
        ],
        description="锚点子矩阵行数分档：按候选内存档取第一个 max_memory_mib 未超限的档；最后一项须为 None 兜底",
    )
    anchor_factor_small: float = Field(default=4.25, ge=0, description="N <= A 时锚点倍率 k_a")
    anchor_factor_large: float = Field(default=5.25, ge=0, description="N > A 时锚点倍率 k_a")
    sq8_min_features: int = Field(default=512, ge=0, description="启用 E_sq8 的最小共享特征数 F")
    sq8_max_features: int = Field(default=65793, ge=0, description="启用 E_sq8 的最大共享特征数 F")
    sq8_matrix_ratio: float = Field(default=0.50, ge=0, description="E_sq8 中 0.50 × M 项的系数")
    sq8_max_spectra: int = Field(default=50000, ge=0, description="E_sq8 中 min(N, 该值) 的谱数上限")

    @field_validator("anchor_rows_by_memory")
    @classmethod
    def _anchor_tiers_ordered(cls, value: list[UmapPeakAnchorRowsSettings]) -> list[UmapPeakAnchorRowsSettings]:
        if not value:
            raise ValueError("anchor_rows_by_memory must not be empty")
        bounds: list[float] = []
        for index, tier in enumerate(value):
            if tier.max_memory_mib is None:
                if index != len(value) - 1:
                    raise ValueError("only the last anchor_rows_by_memory entry may omit max_memory_mib")
            else:
                if index == len(value) - 1:
                    raise ValueError("last anchor_rows_by_memory entry must omit max_memory_mib (fallback)")
                bounds.append(tier.max_memory_mib)
        if any(b >= next_b for b, next_b in zip(bounds, bounds[1:])):
            raise ValueError("anchor_rows_by_memory max_memory_mib must be strictly ascending")
        return value

    @model_validator(mode="after")
    def _sq8_feature_range(self) -> "UmapPeakModelSettings":
        if self.sq8_min_features > self.sq8_max_features:
            raise ValueError("sq8_min_features must be <= sq8_max_features")
        return self


class EhpcStrategySettings(BaseModel):
    """某一类任务的资源策略参数（ehpc.strategies.<type>）。

    系统盘 = ceil(max(system_disk_min, system_disk_ratio[索引] × D))，D 为数据量（GiB）：
    计算型 D = 输入字节数（imzML+ibd），内存型 D = 源 zarr 字节数 / zarr_per_matrix（下载落盘）。
    system_disk_ratio 为倍率数组：[0] 默认倍率，[1] 输出 ion_image_zarr 时倍率
    （raw_convert continuous 数据；预处理启用 peak_align 或 continuous 且未启用 peak_pick）。
    计算型档位取 cpu_levels[1:]（当前 4/8/12/16 核），按输入范围线性升级。
    内存型按源 zarr 的 N（总光谱数）/ F（共享特征数）与镜像全量拟合峰值模型选档：
    peak_full_mib(N, F, R) <= budget_usable_ratio × R；模型常量见 umap_peak_model；
    都不满足时用最大配置（镜像自动抽样）。
    """
    model_config = ConfigDict(extra="forbid")
    input_range_gib: tuple[float, float] | None = Field(
        default=None,
        description="[最小, 最大] 输入范围（GiB）；计算型必填，内存型不使用",
    )
    system_disk_min: int = Field(default=100, ge=10, description="系统盘下限（GiB）")
    system_disk_ratio: list[float] = Field(
        default_factory=lambda: [2.0, 6.0],
        description="系统盘倍率数组：[0] 默认倍率，[1] 输出 ion_image_zarr 时倍率（raw_convert continuous / 预处理）",
    )
    budget_usable_ratio: float = Field(default=0.95, gt=0, le=1, description="内存型全量拟合峰值上限系数（peak_full <= usable_ratio × R）")
    umap_peak_model: UmapPeakModelSettings = Field(
        default_factory=UmapPeakModelSettings,
        description="内存型全量拟合峰值模型拟合常量（随镜像版本同步）",
    )
    zarr_per_matrix: float = Field(default=2.0, gt=0, description="zarr 双份存储：仅用于内存型系统盘 D 估算")

    @field_validator("input_range_gib")
    @classmethod
    def _range_ordered(cls, value: tuple[float, float] | None) -> tuple[float, float] | None:
        if value is not None and value[0] >= value[1]:
            raise ValueError("input_range_gib must be [min, max] with min < max")
        return value


class EhpcCallbackSettings(BaseModel):
    """单个 mode 的回调配置（如 preview 的 feature/tic 各一组）。"""
    model_config = ConfigDict(extra="forbid")
    env: str = Field(description="回调 URL 的环境变量名")
    path: str = Field(description="回调路由")


class EhpcTaskSettings(BaseModel):
    """单个 EHPC 任务的入口、回调与资源策略类别（ehpc.strategies 中按 type 取参数）。"""
    model_config = ConfigDict(extra="forbid")
    type: EhpcTaskType = Field(description="资源策略类别：compute（CPU 线性分核、内存少）/ memory（按全量采样预算选内存）")
    command: list[str] = Field(min_length=1, description="容器启动命令，如 python /app/algorithm_processing.py")
    results_prefix: str = Field(description="manifest 归档前缀，如 hpc-algorithm / hpc-clustering")
    callback_env: str | None = Field(default=None, description="回调 URL 的环境变量名（单回调任务）")
    callback_path: str | None = Field(default=None, description="回调路由（单回调任务）")
    callbacks: dict[str, EhpcCallbackSettings] = Field(
        default_factory=dict, description="按 mode 区分的回调（如 preview 的 feature/tic）",
    )

    @model_validator(mode="after")
    def _validate_callbacks(self) -> "EhpcTaskSettings":
        if not self.callbacks and not (self.callback_env and self.callback_path):
            raise ValueError("either callback_env/callback_path or callbacks is required")
        return self


class EhpcSettings(BaseModel):
    """E-HPC INSTANT 配置。

    E-HPC 是唯一计算后端：配置缺段/残段在启动时即失败，
    不允许绿灯部署后在 Worker 侧逐任务告警才发现。
    """
    model_config = ConfigDict(extra="forbid")
    region: str = Field(default="cn-hangzhou", description="INSTANT/OSS/VPC 所在地域")
    image: str = Field(default="", description="任务镜像地址（所有任务共用，建议固定 digest 或不可变 tag）")
    private_registry: bool = Field(default=True, description="镜像仓库是否需要认证")
    vswitch_id: str = Field(default="", description="VPC 交换机 ID")
    security_group_id: str = Field(default="", description="作业安全组 ID")
    enable_external_ip: bool = Field(default=True, description="作业是否分配公网 IP（拉香港镜像/回调需要）")
    callback_enabled: bool = Field(default=True, description="是否向容器下发回调环境变量")
    callback_base_url: str | None = Field(default=None, description="回调地址前缀；留空用 server.public_base_url，按任务补 callback_path")
    # 下发给作业容器的 STS 凭证有效期：需 ≤ RAM 角色「最大会话时长」
    # （角色默认上限 3600；要超过 3600 须先在 RAM 控制台调高角色上限，上限 43200=12h）
    sts_duration_seconds: int = Field(default=10800, ge=900, le=43200, description="STS 有效期（秒），上限 43200=12 小时")
    # 资源不钉规格（InstanceTypes 留空由 INSTANT 按 Cores/Memory 自选）
    base: EhpcBaseSettings = Field(description="两类策略共用的候选核数、内存比与单价")
    # 不设默认值：缺 strategies 时报错指向配置本身，而不是某个任务提交时才 KeyError
    strategies: dict[EhpcTaskType, EhpcStrategySettings] = Field(
        min_length=1, description="按任务 type 分组的资源策略参数，键须覆盖所有任务的 type",
    )
    tasks: dict[str, EhpcTaskSettings] = Field(default_factory=dict, description="按任务名分组的入口命令与回调")

    @model_validator(mode="after")
    def _validate_ehpc(self) -> "EhpcSettings":
        """启动即校验（原来全部拖到 Worker 提交任务时才逐个报错）：
        1. 基础设施字段非空（image/vswitch/security_group）；
        2. 四个计算任务的入口配置齐全——任务名单以载荷模型为单一真源
           （get_args(ComputeTaskParams)），与提交器注册表同源；
        3. preview 按 mode 选回调（上传的 storage_mode 决定 feature/tic，
           两种都会发生），callbacks 键必须与 PreviewMode 完全一致：
           缺一个则对应 mode 的上传在提交时才失败，拼错则静默无用；
        4. 每个任务的 type 在 strategies 里有对应参数，否则提交时才 KeyError。
        """
        for name in ("image", "vswitch_id", "security_group_id"):
            if not getattr(self, name):
                raise ValueError(f"ehpc.{name} is required")
        missing = {model.task for model in get_args(ComputeTaskParams)} - set(self.tasks)
        if missing:
            raise ValueError(f"ehpc.tasks missing entries: {sorted(missing)}")
        preview = self.tasks.get("preview")
        if preview is not None and set(preview.callbacks) != set(get_args(PreviewMode)):
            raise ValueError(
                "ehpc.tasks.preview.callbacks keys must be exactly "
                f"{sorted(get_args(PreviewMode))} (both feature/tic uploads occur)"
            )
        for name, task in self.tasks.items():
            if task.type not in self.strategies:
                raise ValueError(f"ehpc.tasks.{name}.type {task.type!r} has no ehpc.strategies entry")
        return self


class Config(BaseModel):
    """全局配置模型"""
    model_config = ConfigDict(extra="forbid")
    server: ServerSettings
    email: EmailSettings
    database: DatabaseSettings
    redis: RedisSettings
    celery: CelerySettings
    storage: StorageSettings
    oss: OSSSettings
    ehpc: EhpcSettings
    user: UserSettings
    token: TokenSettings
    admin_info: AdminInfo
    sample_info: SampleInfoSettings
    cors: CORSSettings
