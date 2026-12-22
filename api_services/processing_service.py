#########################
# Processing Service - 业务逻辑层
# 职责：算法处理运行记录的增删改查与 OSS 结果清理。无 FastAPI 依赖。
#########################
from __future__ import annotations

from datetime import datetime
from typing import Any, Sequence

from sqlmodel import select, func, col, or_, update
from sqlmodel.ext.asyncio.session import AsyncSession

from database.db import get_async_engine
from database.atomic_ops import atomic_decrement
from models.processing_models import (
    ExperimentProcessRunInDB,
    ProcessingAlgorithmsConfig,
    ProcessingStatus,
    RAW_CONVERT_MARKER,
)
from models.experiment_models import OriginImzMLInDB
from models.filter_models import RunFilter
from models.file_models import FileInDB
from models.user_models import UserInDB
from api_services.file_service import assert_file_owner
from api_services.experiment_service import get_origin_imzml_by_file_id
from api_helpers.deletion_helper import (
    file_is_deleting,
    run_is_deleting,
    visible_files_clause,
    visible_runs_clause,
)
from api_helpers.processing_helper import (
    assert_origin_ready,
    check_processing_quota,
    run_counts_toward_quota,
    validate_algorithms_config,
)
from exceptions.experiment_exceptions import (
    invalid_process_request_exception,
    process_run_not_found_exception,
    process_run_permission_denied_exception,
    process_run_not_completed_exception,
    zarr_folder_not_found_exception,
)
from tools import utc_time
from tools.logger import get_logger
from storage.oss.oss_storage import OssStorage

logger = get_logger("api_services.processing_service")


#########################
# 增
#########################

async def create_process_run(
    async_session: AsyncSession,
    experiment: OriginImzMLInDB,
    algorithms_config: ProcessingAlgorithmsConfig,
    user_id: int,
) -> ExperimentProcessRunInDB:
    """
    创建算法处理运行记录

    Returns:
        新创建的 ExperimentProcessRunInDB 记录
    """
    run_record = ExperimentProcessRunInDB(
        experiment_id=experiment.id,  # type: ignore
        source_file_id=experiment.source_file_id,
        user_id=user_id,
        params_json=algorithms_config.model_dump_json(),
        status=ProcessingStatus.PROCESSING,
    )
    async_session.add(run_record)
    await async_session.flush()
    return run_record


async def create_raw_convert_run(
    file_id: int,
    user_id: int,
    experiment_id: int,
    async_session: AsyncSession,
) -> tuple[ExperimentProcessRunInDB, bool]:
    """
    创建 raw_convert 类型的处理 run（无算法，直转 spectra_zarr）

    防重复：若同文件已有 processing 状态的 raw_convert run，直接返回已有 run（不限用户）。

    Returns:
        (run_record, is_existing) — is_existing=True 表示返回的是已有记录（防重复命中）
    """
    existing = (
        await async_session.exec(
            select(ExperimentProcessRunInDB).where(
                ExperimentProcessRunInDB.source_file_id == file_id,
                ExperimentProcessRunInDB.params_json == RAW_CONVERT_MARKER,
                ExperimentProcessRunInDB.status == ProcessingStatus.PROCESSING,
            )
        )
    ).first()
    if existing:
        logger.info("raw_convert run already exists for file_id=%s run_id=%s",
                     file_id, existing.id)
        return existing, True

    run = ExperimentProcessRunInDB(
        source_file_id=file_id,
        user_id=user_id,
        experiment_id=experiment_id,
        params_json=RAW_CONVERT_MARKER,
        status=ProcessingStatus.PROCESSING,
    )
    async_session.add(run)
    await async_session.flush()
    return run, False


async def reserve_processing_quota(
    async_session: AsyncSession,
    user_id: int,
) -> bool:
    """提交时原子预占 1 次处理配额。

    条件 UPDATE ... WHERE processing_count_used < max_processing_count 由数据库
    在行锁内判定：并发提交只有一个能在最后一个名额上成功，其余影响 0 行。
    必须和 run 插入放在同一事务；事务回滚时预占一起回滚。
    """
    result = await async_session.exec(
        update(UserInDB)
        .where(
            UserInDB.id == user_id,
            UserInDB.processing_count_used < UserInDB.max_processing_count,
        )
        .values(processing_count_used=UserInDB.processing_count_used + 1)
    )
    return result.rowcount == 1


#########################
# 删
# 删除流程已切换到删除状态位架构（场景 2，删 run）：
# 登记（mark_run_for_deletion）在 composite 层，执行/收尾在 delete_objects_task。
# 旧 delete_process_run 已退役；文件级删除同样走删除状态位（run 输出目录进入文件删除快照）。
#########################


async def refund_processing_count(
    async_session: AsyncSession,
    user_id: int,
) -> None:
    """
    退还单个 run 占用的 1 次处理配额

    原子操作（UPDATE SET processing_count_used = GREATEST(processing_count_used - 1, 0)），
    防止并发丢失更新；GREATEST 保证结果不低于 0。
    """
    await atomic_decrement(
        async_session, UserInDB, user_id,
        "processing_count_used", 1,
    )


async def refund_processing_count_for_file(
    async_session: AsyncSession,
    file_id: int,
) -> int:
    """
    退还指定文件所有 process_run 占用的处理次数（文件级删除路径专用）。

    只退非直转 run——与提交时预占使用同一谓词；失败 run 也占用额度，
    删除时同样退还。finalize_file_deletion / cleanup_failed_experiments 删除
    文件记录时，run 行由 FK 级联删除、out_path 物理清理；若不在删除前按行
    退还，processing_count_used 将永久虚占。必须在 session.delete(file_record)
    之前调用。

    加锁读不可省：run 行还有另一条删除路径 finalize_run_deletion（只锁 run 行），
    普通 SELECT 会读到「对方已退配额但尚未提交」的行 → 同一 run 的配额退两次。
    锁走主键（两段式）：按 source_file_id 加锁是二级索引范围扫描，锁序与按主键
    DELETE 相反，实测死锁（MariaDB 1213）。

    Returns:
        实际退还次数的 run 数量
    """
    run_ids = (await async_session.exec(
        select(ExperimentProcessRunInDB.id).where(
            ExperimentProcessRunInDB.source_file_id == file_id
        )
    )).all()
    if not run_ids:
        return 0

    runs = (await async_session.exec(
        select(
            ExperimentProcessRunInDB.user_id,
            ExperimentProcessRunInDB.params_json,
        )
        .where(ExperimentProcessRunInDB.id.in_(run_ids))  # type: ignore # pylint: disable=no-member
        .with_for_update()
    )).all()

    refunded = 0
    for run_user_id, params_json in runs:
        if run_user_id is None or not run_counts_toward_quota(params_json):
            continue
        await refund_processing_count(async_session, run_user_id)
        refunded += 1

    if refunded:
        logger.info("refunded processing count for file_id=%s runs=%s", file_id, refunded)

    return refunded


#########################
# 改
#########################

async def mark_process_run(
    async_session: AsyncSession,
    run_record: ExperimentProcessRunInDB,
    *,
    status: str = ProcessingStatus.COMPLETED,
    out_path: str | None = None,
    output_size: int | None = None,
    error_message: str | None = None,
) -> None:
    """更新算法处理运行记录状态"""
    run_record.status = status
    run_record.finished_at = utc_time()

    run_record.out_path = out_path
    run_record.output_size = output_size
    run_record.error_message = error_message

    async_session.add(run_record)


async def mark_clustering_run(
    async_session: AsyncSession,
    run_record: ExperimentProcessRunInDB,
    *,
    status: str = ProcessingStatus.COMPLETED,
    error_message: str | None = None,
) -> None:
    """更新聚类分析运行状态（聚类结果写回 out_path，不单独记录路径/大小）"""
    run_record.clustering_status = status
    # 无条件写入（成功时为 None 清空），避免重跑成功后旧错误残留
    run_record.clustering_error_message = error_message
    if status == ProcessingStatus.PROCESSING:
        # 聚类由用户在处理完成后手动触发，created_at/finished_at 均不能代表聚类开始时间
        run_record.clustering_started_at = utc_time()

    async_session.add(run_record)


async def claim_clustering_run(
    async_session: AsyncSession,
    run_id: int,
    claimed_at: datetime,
) -> bool:
    """条件抢占聚类：仅当 clustering_status 为空时置为 processing。

    UPDATE ... WHERE clustering_status IS NULL 由数据库在行锁内判定，两个并发
    请求只有一个能抢到；抢不到的请求重新读取记录并按幂等语义返回。
    claimed_at 写入 clustering_started_at，回滚时用它做归属 guard，避免误复位
    另一个请求的新 claim。
    """
    result = await async_session.exec(
        update(ExperimentProcessRunInDB)
        .where(
            ExperimentProcessRunInDB.id == run_id,
            ExperimentProcessRunInDB.clustering_status.is_(None),
        )
        .values(
            clustering_status=ProcessingStatus.PROCESSING,
            clustering_started_at=claimed_at,
            clustering_error_message=None,
        )
    )
    return result.rowcount == 1


#########################
# 查
#########################

async def get_process_run_by_id(
    async_session: AsyncSession,
    run_id: int,
    *,
    include_deleting: bool = False,
) -> ExperimentProcessRunInDB | None:
    """根据 run ID 查询记录。

    默认拒绝删除流程中的 run：DELETING / DELETE_FAILED 一律按不存在处理
    （返回 None，调用方已有的 not-found 分支天然拦截），删除登记与回调
    检查用 include_deleting=True 显式放行。
    """
    record = (
        await async_session.exec(
            select(ExperimentProcessRunInDB).where(
                ExperimentProcessRunInDB.id == run_id))).first()

    if (not include_deleting
            and record is not None
            and run_is_deleting(record.status)):
        logger.warning(
            "run is being deleted, treat as not found run_id=%s status=%s",
            run_id, record.status,
        )
        return None

    return record


def build_run_filters(filters: RunFilter) -> list[Any]:
    """RunFilter → SQL 谓词列表（同一字段多值 OR，即任一关键词命中）

    两个字段均为模糊匹配，空值不产生谓词（归一化已在 Filter 模型内完成）。
    """
    clauses: list[Any] = []
    fuzzy_fields = (
        (FileInDB.filename, filters.filename),
        (ExperimentProcessRunInDB.params_json, filters.params),
    )
    for column, values in fuzzy_fields:
        if values:
            clauses.append(or_(*[col(column).like(f"%{value}%") for value in values]))
    return clauses


async def get_user_runs(
    async_session: AsyncSession,
    user_id: int,
    filters: RunFilter,
    page: int = 1,
    size: int = 10,
) -> tuple[Sequence[dict], int]:
    """分页查询当前用户的所有 run（含源文件名），支持文件名/参数模糊搜索。

    删除流程中的 run（DELETING / DELETE_FAILED）不展示：删除登记后立即从
    列表消失，接口语义与文件删除一致（前端零改动）。
    源文件处于删除流程时同样不展示——文件删除只置 file 行状态，run 行要等
    finalize 才级联消失，不按文件状态过滤会让「已 404 的文件」的 run 长期可见
    （OSS 删除失败落 DELETE_FAILED 时是永久可见），且 run 详情还能给出 zarr 路径。
    """
    base_query = (
        select(ExperimentProcessRunInDB, FileInDB.filename)
        .join(FileInDB, ExperimentProcessRunInDB.source_file_id == FileInDB.file_id)  # type:ignore
        .where(ExperimentProcessRunInDB.user_id == user_id)
        .where(visible_runs_clause())
        .where(visible_files_clause())
    )
    # 模糊过滤（file_api 惯例：传了才匹配，没传恒真不过滤；同字段多值 OR）；
    # 直转 run 的 params_json 为 __RAW_CONVERT__ 标记，天然参与 LIKE 匹配
    for clause in build_run_filters(filters):
        base_query = base_query.where(clause)

    total = (await async_session.exec(
        select(func.count()).select_from(base_query.subquery()))).one()  # pylint: disable=not-callable
    offset = (page - 1) * size
    rows = (await async_session.exec(
        base_query
        .order_by(col(ExperimentProcessRunInDB.created_at).desc(), col(ExperimentProcessRunInDB.id).desc()) #pylint: disable=no-member
        .offset(offset)
        .limit(size)
    )).all()
    return [
        {**row[0].model_dump(), "filename": row[1]}
        for row in rows
    ], total


#########################
# 校验
#########################

async def validate_process_request(
    current_user: UserInDB,
    algorithms_config: ProcessingAlgorithmsConfig,
) -> bool:
    """
    纯校验，不查 DB。校验通过返回 True。

    校验链：
    1. 用户处理配额未超限
    2. 算法配置至少选中一个算法
    """
    if not check_processing_quota(current_user):
        logger.warning("processing quota exceeded user=%s", current_user.id)
        return False

    if validate_algorithms_config(algorithms_config) is None:
        logger.warning("no algorithm selected user=%s", current_user.id)
        return False

    return True


async def validate_clustering_request(
    async_session: AsyncSession,
    run_id: int,
    current_user: UserInDB,
) -> ExperimentProcessRunInDB:
    """
    校验聚类分析请求，返回通过校验的 run_record。

    校验链：
    1. run 记录存在
    2. 权限：管理员或记录所有者
    3. 算法处理已完成
    4. 算法输出路径不为空
    5. 聚类未在处理中

    Raises:
        invalid_process_request_exception
    """
    run_record = await get_process_run_by_id(async_session, run_id)
    if not run_record:
        logger.warning("run not found for clustering run_id=%s", run_id)
        raise invalid_process_request_exception

    # 删除流程中的文件不接受聚类请求：聚类结果写回源 zarr，而快照删除可能
    # 已清掉该目录，迟到的 FC 写入会成为孤儿对象；文件缺失仅防御
    # （外键级联删除保证 run 存在时源文件必然存在）
    file_status = (await async_session.exec(
        select(FileInDB.status).where(FileInDB.file_id == run_record.source_file_id)
    )).first()
    if file_status is None or file_is_deleting(file_status):
        logger.warning("file is being deleted, reject clustering run_id=%s file_id=%s",
                       run_id, run_record.source_file_id)
        raise invalid_process_request_exception

    if not (current_user.identity == "admin" or run_record.user_id == current_user.id):
        logger.warning("clustering permission denied run_id=%s user=%s", run_id, current_user.id)
        raise invalid_process_request_exception

    if run_record.status != ProcessingStatus.COMPLETED:
        logger.warning("clustering run not completed run_id=%s status=%s", run_id, run_record.status)
        raise invalid_process_request_exception

    if not run_record.out_path:
        logger.warning("clustering run out_path empty run_id=%s", run_id)
        raise invalid_process_request_exception

    if run_record.clustering_status == ProcessingStatus.PROCESSING:
        logger.info("clustering already in progress run_id=%s", run_id)
        return run_record

    return run_record


async def get_zarr_matrix_shape(source_zarr_path: str) -> tuple[int, int]:
    """读源 zarr 元数据，返回 (总光谱数 N, 共享 m/z 特征数 F)。

    N 取 axes/coordinates/zarr.json 的 shape[0]，F 取 axes/mz/zarr.json 的 shape[0]；
    镜像按 N/F 做 UMAP 全量拟合峰值预算，后端内存型选档用同一组值。
    元数据缺失/非法时返回 400；OSS 超时/服务端故障由存储层抛 5xx，
    不把瞬时故障伪装成客户端错误。镜像自己也要读这两个文件，提前拦掉省一次计费作业。
    """
    root = source_zarr_path.rstrip("/")
    lengths: list[int] = []
    for axis in ("coordinates", "mz"):
        data = await OssStorage.get_json_object(f"{root}/axes/{axis}/zarr.json")
        shape = (data or {}).get("shape")
        if (not isinstance(shape, list) or not shape
                or not isinstance(shape[0], int) or shape[0] <= 0):
            logger.warning("zarr axis metadata unavailable path=%s axis=%s",
                           source_zarr_path, axis)
            raise invalid_process_request_exception
        lengths.append(shape[0])
    return lengths[0], lengths[1]


async def get_origin_for_processing(
    async_session: AsyncSession,
    file_id: int,
    current_user: UserInDB,
    allow_public: bool = False,
) -> tuple[OriginImzMLInDB, str, dict, int | None]:
    """
    校验文件归属 + 获取就绪的 origin 记录。

    Args:
        file_id: 源文件内部 id（public_id 由 api 层换算，本层只认 file_id）
        allow_public: 若为 True 且文件已公开，跳过所有权校验（用于公开文件的 raw_convert）

    Returns:
        (origin, filename, metadata, default_run_id)

    Raises:
        invalid_process_request_exception
    """
    file_record = (
        await async_session.exec(
            select(FileInDB).where(FileInDB.file_id == file_id)
        )
    ).first()
    if not file_record:
        logger.warning("file not found file_id=%s user=%s", file_id, current_user.id)
        raise invalid_process_request_exception

    # 删除流程中的文件不接受新处理请求：run 的 out_path 不会进入删除快照，
    # 登记后创建的 run 输出会成为孤儿对象
    if file_is_deleting(file_record.status):
        logger.warning("file is being deleted, reject processing file_id=%s user=%s",
                       file_id, current_user.id)
        raise invalid_process_request_exception

    skip_ownership = allow_public and file_record.is_public
    if not skip_ownership:
        if not await assert_file_owner(async_session, file_record, current_user):
            logger.warning("file permission denied file_id=%s user=%s", file_id, current_user.id)
            raise invalid_process_request_exception

    origin = await get_origin_imzml_by_file_id(async_session, file_id)
    if not origin:
        logger.warning("origin not found file_id=%s", file_id)
        raise invalid_process_request_exception
    if not assert_origin_ready(origin):
        logger.warning("origin not ready file_id=%s status=%s", file_id, origin.status)
        raise invalid_process_request_exception

    # 提取需要写入 Zarr 的元数据字段
    metadata = {
        "filename": file_record.filename,                       # Zarr: 原始文件名
        "ionisation_source": file_record.ionisation_source or "", # Zarr: 离子源类型（如 MALDI、ESI）
        "instrument_model": file_record.instrument_model or "",
        "analyzer": file_record.analyzer or "",                 # Zarr: 质量分析器类型（如 TOF、Orbitrap）
        "pixel_size_horizontal": file_record.pixel_size_horizontal or 0.0,  # Zarr: 水平像素尺寸 (μm)
        "pixel_size_vertical": file_record.pixel_size_vertical or 0.0,      # Zarr: 垂直像素尺寸 (μm)
        "polarity": file_record.polarity or "",                 # Zarr: 极性（positive / negative）
    }
    return origin, file_record.filename, metadata, file_record.default_run_id


async def rollback_process_run(
    async_session: AsyncSession,
    run_record: ExperimentProcessRunInDB | None,
) -> None:
    """
    算法处理运行失败时的统一回滚

    1. 回滚当前 DB 事务
    2. 开新 session 删除 PROCESSING 状态的 run 记录

    FC 未正常回调时无法从 run 记录获得可靠对象键，未持久化的 OSS 输出由
    bucket 生命周期规则清理。
    """
    if run_record is None:
        await async_session.rollback()
        return

    _run_id = run_record.id

    await async_session.rollback()

    if _run_id is not None:
        async with AsyncSession(get_async_engine()) as cleanup_session:
            record = await get_process_run_by_id(cleanup_session, _run_id)
            if record and record.status == ProcessingStatus.PROCESSING:
                # 提交时预占的配额随 run 一起回滚；直转 run 不占配额，不退还
                if (
                    record.user_id is not None
                    and run_counts_toward_quota(record.params_json)
                ):
                    await refund_processing_count(cleanup_session, record.user_id)
                await cleanup_session.delete(record)
                await cleanup_session.commit()
                logger.info("rolled back process run run_id=%s", _run_id)


async def rollback_clustering_run(
    async_session: AsyncSession,
    run_id: int | None,
    claimed_at: datetime | None = None,
) -> None:
    """
    聚类触发失败时的统一回滚：复位 clustering_status 至未执行（None）

    与 rollback_process_run 删行不同：聚类状态是 run 行上的列，且 dispatch 失败
    发生在标记 PROCESSING 并 commit 之后，async_session.rollback() 撤不回已提交
    的状态。开新 session 复位为 None，用户可立即重试；不复位则被「已 processing」
    幂等早退挡住，只能等 stale 兜底标 FAILED 后由运维置空重跑。

    claimed_at 不为空时只复位本次抢占的那一行（clustering_started_at 相同），
    避免迟到的回滚把用户重试后产生的新 claim 复位掉。
    """
    await async_session.rollback()
    if run_id is None:
        return

    async with AsyncSession(get_async_engine()) as cleanup_session:
        stmt = (
            update(ExperimentProcessRunInDB)
            .where(
                ExperimentProcessRunInDB.id == run_id,
                ExperimentProcessRunInDB.clustering_status == ProcessingStatus.PROCESSING,
            )
            .values(
                clustering_status=None,
                clustering_started_at=None,
                clustering_error_message=None,
            )
        )
        if claimed_at is not None:
            stmt = stmt.where(ExperimentProcessRunInDB.clustering_started_at == claimed_at)
        result = await cleanup_session.exec(stmt)
        await cleanup_session.commit()
        if result.rowcount:
            logger.info("rolled back clustering status run_id=%s", run_id)


#########################
# zarr 文件夹访问
#########################

async def assert_zarr_folder_access(
    async_session: AsyncSession,
    run_id: int,
    current_user: UserInDB,
) -> ExperimentProcessRunInDB:
    """
    校验 zarr 文件夹访问权限。

    校验链：
    1. run 记录存在
    2. 权限：管理员 / 公开记录 / 记录所有者
    3. 状态必须为 COMPLETED
    4. 输出路径不为空

    聚类结果写回 out_path 内部，统一按算法结果 zarr 校验。

    Returns:
        通过校验的 run_record

    Raises:
        process_run_not_found_exception
        process_run_permission_denied_exception
        process_run_not_completed_exception
        zarr_folder_not_found_exception
    """
    # 1. 查询 run 记录
    run_record = await get_process_run_by_id(async_session, run_id)
    if not run_record:
        raise process_run_not_found_exception

    # 2. 权限校验：管理员 / 记录所有者 / 公开文件的 raw_convert run
    is_authorized = current_user.identity == "admin" or run_record.user_id == current_user.id
    if not is_authorized and run_record.params_json == RAW_CONVERT_MARKER:
        # 公开文件的 raw_convert run 允许任何登录用户查看；
        # 源文件处于删除流程时一律拒绝：文件删除只置 file 行状态，run 行要等 finalize
        # 才级联消失，不拦会让「已 404 的文件」的输出在删除窗口内仍可被任意登录用户取走
        file_record = (
            await async_session.exec(
                select(FileInDB).where(FileInDB.file_id == run_record.source_file_id)
            )
        ).first()
        if file_record and file_record.is_public and not file_is_deleting(file_record.status):
            is_authorized = True

    if not is_authorized:
        raise process_run_permission_denied_exception

    # 3. 状态校验
    if run_record.status != ProcessingStatus.COMPLETED:
        raise process_run_not_completed_exception

    # 4. 输出路径校验
    if not run_record.out_path:
        raise zarr_folder_not_found_exception

    return run_record
