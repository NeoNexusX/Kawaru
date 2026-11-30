#########################
# Refdb - 参考数据库（HMDB / KEGG）连接
# 职责: 应用内会话依赖、导入工具用的独立 engine、自动建库、"库/表还不存在"的错误识别与转换
# 说明:
#   - 与业务库同一个 MariaDB 实例、同一套账号，只是库名不同（配置 refdb.db_name）
#   - 参考库随时可以由服务器磁盘上的数据重建，不在 CD 的 mariadb-dump 备份范围内（备份只导业务库）
#   - 导入之前库和表都不存在：查询会报 1049 / 1146，由 translate_missing_refdb 转成各接口的 503；
#     代码改了表结构而同步没成功（旧表还在）时报 1054，同样按"未导入"处理，同步也会据此重建
#########################
from __future__ import annotations

from collections.abc import AsyncGenerator, Iterator
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path
from typing import Annotated

from fastapi import Depends, HTTPException
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlalchemy.pool import NullPool
from sqlmodel.ext.asyncio.session import AsyncSession

from boot.config import get_config
from database.db import build_database_url
from tools.logger import get_logger

logger = get_logger("database.refdb")

# MariaDB 错误码：1049 Unknown database / 1146 Table doesn't exist（参考库还没导入）、
# 1054 Unknown column（表还是旧结构：代码加了列，同步却没成功）。参考库的表都由模型生成，1054 只会是这种情况
_MISSING_SCHEMA_ERRORS = frozenset({1049, 1146, 1054})

_REFDB_ENGINE: AsyncEngine | None = None


def refdb_name() -> str:
    """参考库库名（配置 refdb.db_name）"""
    return get_config().refdb.db_name


def refdb_data_root() -> Path | None:
    """参考数据根目录（配置 refdb.data_root，容器内路径）；空白或 null 视为未配置"""
    value = (get_config().refdb.data_root or "").strip()
    return Path(value) if value else None


def get_refdb_engine() -> AsyncEngine:
    """应用内参考库 engine（进程内单例，连接池比业务库小）"""
    global _REFDB_ENGINE  # pylint: disable=global-statement
    if _REFDB_ENGINE is None:
        config = get_config()
        _REFDB_ENGINE = create_async_engine(
            build_database_url(config.refdb.db_name),
            pool_pre_ping=True,
            pool_size=config.refdb.pool_size,
            max_overflow=config.refdb.max_overflow,
            pool_recycle=config.database.pool_recycle,
        )
        logger.info("Refdb async engine initialized db=%s", config.refdb.db_name)
    return _REFDB_ENGINE


async def get_refdb_session() -> AsyncGenerator[AsyncSession, None]:
    """参考库会话（接口依赖）：只读查询，不需要提交"""
    async with AsyncSession(get_refdb_engine()) as session:
        yield session


RefdbSessionDep = Annotated[AsyncSession, Depends(get_refdb_session)]


@asynccontextmanager
async def standalone_refdb_engine() -> AsyncGenerator[AsyncEngine, None]:
    """导入工具用：NullPool 的独立 engine（不碰应用连接池），退出即释放"""
    engine = create_async_engine(build_database_url(refdb_name()), poolclass=NullPool, pool_pre_ping=True)
    try:
        yield engine
    finally:
        await engine.dispose()


async def ensure_refdb_database() -> None:
    """自动建库：CREATE DATABASE IF NOT EXISTS，字符集 / 排序规则与业务库一致"""
    escaped = refdb_name().replace("`", "``")
    engine = create_async_engine(
        build_database_url("mysql"),
        isolation_level="AUTOCOMMIT",
        poolclass=NullPool,
    )
    try:
        async with engine.connect() as connection:
            await connection.execute(
                text(
                    f"CREATE DATABASE IF NOT EXISTS `{escaped}` "
                    "CHARACTER SET utf8mb4 COLLATE utf8mb4_unicode_ci"
                )
            )
    finally:
        await engine.dispose()


def is_refdb_missing_error(exc: BaseException) -> bool:
    """参考库或表还不存在（尚未导入），或表结构落后于代码：驱动错误码 1049 / 1146 / 1054"""
    args = getattr(getattr(exc, "orig", None), "args", ())
    return bool(args) and args[0] in _MISSING_SCHEMA_ERRORS


@contextmanager
def translate_missing_refdb(not_loaded: HTTPException) -> Iterator[None]:
    """把"库 / 表还不存在或结构过旧"转成调用方给定的 503；其它数据库错误原样抛出"""
    try:
        yield
    except DBAPIError as exc:
        if is_refdb_missing_error(exc):
            raise not_loaded from exc
        raise
