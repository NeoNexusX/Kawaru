from datetime import datetime
from enum import Enum
from pydantic import FiniteFloat, model_validator
from sqlmodel import Field, SQLModel, Relationship
from sqlalchemy import Column, Integer, BigInteger, Float
from constants.legacy_instruments import legacy_instrument
from tools import generate_public_id, utc_time
from boot.config import get_config
from models.link_models import UserFileLink
from models.user_models import UserInDB
from models.auth import OssStsToken



# 模型字段配置来自 config
config = get_config()
storage_config = config.storage
sample_config = config.sample_info
user_config = config.user


class FileStatus(str, Enum):
    """文件处理状态枚举"""
    UPLOADING = "uploading"
    COMPLETED = "completed"
    FAILED = "failed"
    # 删除流程状态位（OSS 先删、DB 后删、失败标记）
    DELETING = "deleting"            # 删除已登记：OSS 清理进行中，读侧拒绝、回调丢弃
    DELETE_FAILED = "delete_failed"  # OSS 清理失败：行保留作为任务记录，等兜底重投


class FileBase(SQLModel):
    """公共字段,供数据库与返回模型复用"""

    filename: str = Field(max_length=storage_config.max_filename_length)
    file_type: str = Field(default="", max_length=storage_config.max_file_type_length)
    # 【实验类型字段】用于定位对应的实验表(如 imzML/raw 等),由前端上传时指定
    experiment_type: str = Field(default="",
                                 description="实验类型(imzml/raw等),用于定位实验表",
                                 max_length=sample_config.max_experiment_type_length,)
    size: int = Field(default=0,sa_column=Column(BigInteger, nullable=False, default=0))
    storage_type: str = Field(default="oss", max_length=64)
    file_verify_code: str | None = Field(default=None, max_length=32)

    # 样本信息字段
    organism: str = Field(default="",description="样本所属物种",max_length=sample_config.max_organism_length,)
    organism_part: str = Field(default="",
                               description="样本来源组织",
                               max_length=sample_config.max_organism_part_length,)
    condition: str = Field(default="",description="样本状态",max_length=sample_config.max_condition_length,)
    sample_growth_conditions: str = Field(default="",
                                          description="样本生长或处理条件(选填)",
                                          max_length=sample_config.max_sample_growth_conditions_length,)
    sample_stabilization: str = Field(default="",description="样本稳定方式",max_length=sample_config.max_sample_stabilization_length,)
    tissue_modification: str = Field(default="",description="组织修饰方式",max_length=sample_config.max_tissue_modification_length,)
    maldi_matrix: str = Field(default="",description="MALDI 基质",max_length=sample_config.max_maldi_matrix_length,)
    maldi_matrix_application: str = Field(default="",
                                          description="基质施加方式",
                                          max_length=sample_config.max_maldi_matrix_application_length,)
    solvent: str = Field(default="",description="使用溶剂(选填)",max_length=sample_config.max_solvent_length,)
    is_public: bool = Field(default=False, description="是否公开文件")
    spectrum_mode: str = Field(default="profile", max_length=32, description="谱图模式: profile | centroid")
    storage_mode: str = Field(default="continuous", max_length=32, description="存储模式: continuous | processed")

    #质谱相关系数
    polarity: str = Field(default="",description="极性 (Polarity), 如 positive, negative",max_length=sample_config.max_polarity_length,)
    ionisation_source: str = Field(default="",description="电离源, 如 MALDI, ESI, DESI",max_length=sample_config.max_ionisation_source_length,)
    instrument_model: str = Field(default="", description="仪器型号", max_length=sample_config.max_instrument_types_length)
    analyzer: str = Field(default="",description="质量分析器 (Analyzer), 如 TOF, Orbitrap, FTICR",max_length=sample_config.max_analyzer_length,)
    pixel_size_horizontal: float = Field(default=0.0,description="像素尺寸 - 水平方向 (Pixel Size, Horizontal)，单位通常为微米 (µm)",
                                         sa_column=Column(Float, nullable=False, default=0.0),)
    pixel_size_vertical: float = Field(default=0.0,description="像素尺寸 - 垂直方向 (Pixel Size, Vertical)，单位通常为微米 (µm)",
                                       sa_column=Column(Float, nullable=False, default=0.0),)
    resolving_power: float = Field(default=0.0,description="分辨率 (Resolving Power)，如 100000（无单位，或指 FWHM）",
                                   sa_column=Column(Float, nullable=False, default=0.0),)
    mz: float = Field(default=0.0,description="质荷比 (m/z, Mass-to-Charge Ratio)",
                      sa_column=Column(Float, nullable=False, default=0.0),)


class _InstrumentInput:
    @model_validator(mode="after")
    def _split_legacy_model(self):
        if "instrument_model" in self.model_fields_set:
            if self.instrument_model is None:
                raise ValueError("instrument_model must not be null")
        elif match := legacy_instrument(self.analyzer):
            self.instrument_model, self.analyzer = match
        return self


class FileCreate(_InstrumentInput, FileBase):
    """创建文件时的请求模型"""


class FilePatch(_InstrumentInput, SQLModel):
    """修改文件元数据的请求模型（部分更新，只改请求中出现的字段）

    可改范围：样本属性 + 仪器参数（极性/电离源/仪器型号/分析器/像素尺寸/分辨率/m/z）。
    公开状态（is_public）不在修改范围：仅允许 False→True 的单向变更，
    走 set_public 专用接口。
    禁改：spectrum_mode / storage_mode（描述 imzML 文件自身的数据格式；上传完成回调
    按 storage_mode 选择预览模式，改动会与实际文件及已生成的预览不一致）、
    experiment_type（定位实验表，改动会断裂 origin 关联）、filename
    （影响下载文件名与秒传复用判定，需与前端单独对齐）及一切系统字段
    （size、path、status、file_verify_code、storage_type 等）。
    """
    organism: str | None = Field(default=None, max_length=sample_config.max_organism_length)
    organism_part: str | None = Field(default=None, max_length=sample_config.max_organism_part_length)
    condition: str | None = Field(default=None, max_length=sample_config.max_condition_length)
    sample_growth_conditions: str | None = Field(default=None, max_length=sample_config.max_sample_growth_conditions_length)
    sample_stabilization: str | None = Field(default=None, max_length=sample_config.max_sample_stabilization_length)
    tissue_modification: str | None = Field(default=None, max_length=sample_config.max_tissue_modification_length)
    maldi_matrix: str | None = Field(default=None, max_length=sample_config.max_maldi_matrix_length)
    maldi_matrix_application: str | None = Field(default=None, max_length=sample_config.max_maldi_matrix_application_length)
    solvent: str | None = Field(default=None, max_length=sample_config.max_solvent_length)
    # 仪器参数
    polarity: str | None = Field(default=None, max_length=sample_config.max_polarity_length)
    ionisation_source: str | None = Field(default=None, max_length=sample_config.max_ionisation_source_length)
    instrument_model: str | None = Field(default=None, max_length=sample_config.max_instrument_types_length)
    analyzer: str | None = Field(default=None, max_length=sample_config.max_analyzer_length)
    # 数值型仪器参数须为非负有限数（0 即未填写，与入库默认值一致）。
    # 拒绝 NaN/Infinity：请求体 JSON 解析会接受这两个字面量，但数据库存不了
    pixel_size_horizontal: FiniteFloat | None = Field(default=None, ge=0)
    pixel_size_vertical: FiniteFloat | None = Field(default=None, ge=0)
    resolving_power: FiniteFloat | None = Field(default=None, ge=0)
    mz: FiniteFloat | None = Field(default=None, ge=0)


class FilePublic(FileBase):
    """对外返回的文件信息（通用元数据，不含 OSS 上传临时凭证）

    不含内部自增 file_id：对外标识一律用 public_id（自增 id 可枚举）。
    """

    # 内容指纹（MD5）仅内部使用：OSS 对象键、秒传去重、FC 回调校验。
    # 对外一律不返回——匿名/任意登录用户拿到它即可通过预检秒传成为文件持有者
    # （进而可改元数据、置公开、删除），因此序列化时显式排除。
    file_verify_code: str | None = Field(default=None, exclude=True, max_length=32)
    # 对外唯一标识：分享页 URL、下载、元数据、删除等所有对外接口均按 public_id 调用
    public_id: str
    status: str = Field(default="", max_length=32, description="文件处理状态: uploading, completed, failed, deleting, delete_failed")
    uploaded_at: datetime
    download_count: int
    last_downloaded_at: datetime
    first_uploaded_by: str | None = Field(default=None, description="首次上传该文件的用户名")
    is_reuse: bool = Field(default=False, description="是否为复用已有文件（秒传）")
    default_run_id: int | None = Field(default=None, description="指向默认展示的 raw_convert/algo run")
    # 预览图目录（FC 回调写入，尾带 /，如 images/{public_id}/）：前端按约定拼接 preview.jpg；
    # 为空表示预览图尚未生成，前端显示占位图；public_id 为随机前缀，前端亦可凭它按约定自行拼接
    image_path: str | None = Field(default=None, description="预览图片目录的 OSS 对象键（尾带 /），为空表示尚未生成")


class FileOssUploadResponse(FilePublic):
    """OSS 上传接口专用响应模型，附加 STS 临时凭证及写入路径"""

    oss_sts_token: OssStsToken | None = Field(default=None)
    oss_bucket: str | None = Field(default=None, description="OSS存储桶(仅用于OSS存储类型)")
    oss_path: str | None = Field(default=None, description="OSS上传路径(仅用于OSS存储类型)")
    oss_region_id: str | None = Field(default=None, description="OSS区域ID(仅用于OSS存储类型)")


class FileInDB(FileBase, table=True):
    """数据库模型"""

    file_id: int | None = Field(default=None, primary_key=True, sa_column_kwargs={"autoincrement": True})  # 文件编号(自增主键)
    # 公开分享标识：base62 随机串 16 位（62^16 ≈ 2^95），不可枚举（禁止用自增 file_id 对外分享）
    public_id: str = Field(default_factory=generate_public_id, max_length=16, index=True, unique=True)
    is_public: bool = Field(default=False, description="是否公开文件")
    path: str = Field(max_length=getattr(storage_config, "max_path_length", 128))  # 存储路径(长度限制取ext4文件系统限制路径最大长度255字符)

    status: str = Field(default="", max_length=32, description="文件处理状态: uploading, completed, failed, deleting, delete_failed")
    first_uploaded_by: str | None = Field(default=None, max_length=user_config.max_username_length, description="首次上传该文件的用户名")
    # 与 UserInDB 的多对多关系
    owners: list[UserInDB] = Relationship(back_populates="files", link_model=UserFileLink)
    uploaded_at: datetime = Field(default_factory=utc_time, index=True)  # 上传时间
    last_downloaded_at: datetime = Field(default_factory=utc_time, index=True)  # 最近下载时间
    download_count: int = Field(default=0)  # 下载次数
    image_path: str | None = Field(default=None, max_length=255, description="预览图片目录在 OSS 上的对象键（尾带 /，如 images/{public_id}/），由 FC 回调写入；具体文件名由消费方按 preview.jpg/preview_2.jpg/preview_3.jpg 约定拼接")
    default_run_id: int | None = Field(default=None, sa_column=Column(Integer, nullable=True), description="指向默认展示的 raw_convert/algo run")
    # 压缩率 = 上传 zip 实际大小 / 压缩前大小（size 字段），由 FC 回调写入；
    # 值越小压缩收益越大，供下载分流（打包 zip vs RAW 直链）参考；NULL 表示回调未完成
    compression_ratio: float | None = Field(
        default=None,
        sa_column=Column(Float, nullable=True),
        description="压缩率 = zip实际大小 / 压缩前大小，FC 回调时写入",
    )
    # 删除登记时间：置 DELETING 时写入，兜底扫描据此判定「停留过久的 DELETING」
    delete_marked_at: datetime | None = Field(
        default=None,
        description="删除登记时间（DELETING/DELETE_FAILED 状态的置位时间）",
    )

class OssDownloadFile(SQLModel):
    """RAW 直链下载的单个文件"""

    filename: str   # "Brain01.imzML" / "Brain01.ibd"
    url: str        # 预签名下载 URL
    size: int       # 字节


class RawDownloadResponse(SQLModel):
    """RAW 直链下载接口的完整响应"""

    files: list[OssDownloadFile]


class ZarrFolderAccess(SQLModel):
    """zarr 结果目录访问信息 — 前端拿到根 URL 后自行拼接 zarr 对象路径读取"""
    zarr_url: str = Field(
        description="zarr 根目录的 CDN URL（尾带 /），如 https://cdn.example.com/processed/run_xxx.zarr/"
    )
