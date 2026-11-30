"""add hmdb index tables

Revision ID: 1c9f7ef15072
Revises: d3f8a2c61b47
Create Date: 2026-11-30 12:00:00.000000

HMDB 代谢物索引库（两张表，与 SI 注释库 annotation_entry 相互独立，不动旧表）：
- hmdb_release     当前导入的数据版本（单行）；version 同时是磁盘上的版本目录名
- hmdb_metabolite  accession → XML 相对路径（rel_path 相对版本目录，与 hmdb.sqlite 一致）
- 只建表，不播种数据；数据由 tools/hmdb_import.py 从 hmdb.sqlite 单事务全量导入
  （表结构走迁移、数据走工具，与 annotation_entry 同一口径）
- XML 正文不入库，在服务器本地磁盘：{storage.hmdb_xml_root}/{version}/{rel_path}
- 两表无外键：导入工具在同一事务里整体替换，一致性由事务保证
"""
from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = '1c9f7ef15072'
down_revision: str | Sequence[str] | None = 'd3f8a2c61b47'
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Upgrade schema."""
    op.create_table(
        'hmdb_release',
        sa.Column('version', sa.String(length=32), nullable=False),
        sa.Column('dataset', sa.String(length=64), nullable=False),
        sa.Column('metabolite_count', sa.Integer(), nullable=False),
        sa.Column('built_at', sa.DateTime(), nullable=True),
        sa.Column('imported_at', sa.DateTime(), nullable=False),
        sa.PrimaryKeyConstraint('version'),
    )
    op.create_table(
        'hmdb_metabolite',
        sa.Column('accession', sa.String(length=16), nullable=False),
        sa.Column('rel_path', sa.String(length=255), nullable=False),
        sa.PrimaryKeyConstraint('accession'),
    )


def downgrade() -> None:
    """Downgrade schema."""
    op.drop_table('hmdb_metabolite')
    op.drop_table('hmdb_release')
