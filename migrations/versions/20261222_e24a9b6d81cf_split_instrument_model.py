"""Separate instrument models from analyzers in files and collections.

仅拆分已知完整型号。保留自填分析器和实际电离源，不改存量 Zarr。
降级时旧文件只有一列，优先保留已识别的型号，手改过的分析器优先于型号。
"""

from alembic import op
import sqlalchemy as sa

from constants.legacy_instruments import LEGACY_INSTRUMENTS, split_analyzers

revision = "e24a9b6d81cf"
down_revision = "d3f8a2c61b47"
branch_labels = None
depends_on = None

files = sa.table("fileindb", sa.column("instrument_model", sa.String(128)), sa.column("analyzer"))
collections = sa.table(
    "datacollection",
    sa.column("id"),
    sa.column("instrument_model", sa.JSON()),
    sa.column("analyzer", sa.JSON()),
)


def _update_collections(*, downgrade: bool = False) -> None:
    conn = op.get_bind()
    last_id = 0
    while rows := conn.execute(
        sa.select(collections).where(collections.c.id > last_id).order_by(collections.c.id).limit(500)
    ).all():
        changes = []
        for row in rows:
            if downgrade:
                analyzers = list(dict.fromkeys([*row.analyzer, *row.instrument_model]))
                changes.append({"row_id": row.id, "analyzer": analyzers})
            else:
                models, analyzers = split_analyzers(row.analyzer)
                changes.append({"row_id": row.id, "instrument_model": models, "analyzer": analyzers})
        conn.execute(collections.update().where(collections.c.id == sa.bindparam("row_id")), changes)
        last_id = rows[-1].id


def upgrade() -> None:
    op.add_column(
        "fileindb", sa.Column("instrument_model", sa.String(128), nullable=False, server_default="")
    )
    op.add_column("datacollection", sa.Column("instrument_model", sa.JSON(), nullable=True))

    # MariaDB 单表 UPDATE 按赋值顺序求值，先取原 analyzer 写型号。
    key = sa.func.lower(sa.func.trim(files.c.analyzer))
    op.execute(
        files.update()
        .where(key.in_(LEGACY_INSTRUMENTS.keys()))
        .ordered_values(
            (files.c.instrument_model, sa.case({k: v[0] for k, v in LEGACY_INSTRUMENTS.items()}, value=key)),
            (files.c.analyzer, sa.case({k: v[1] for k, v in LEGACY_INSTRUMENTS.items()}, value=key)),
        )
    )
    _update_collections()

    with op.batch_alter_table("fileindb") as batch:
        batch.alter_column(
            "instrument_model", existing_type=sa.String(128), existing_nullable=False, server_default=None
        )
    with op.batch_alter_table("datacollection") as batch:
        batch.alter_column("instrument_model", existing_type=sa.JSON(), nullable=False)


def downgrade() -> None:
    key = sa.func.lower(files.c.instrument_model)
    inferred = sa.case({k: v[1] for k, v in LEGACY_INSTRUMENTS.items()}, value=key)
    op.execute(
        files.update()
        .where(files.c.instrument_model != "", sa.or_(files.c.analyzer == inferred, files.c.analyzer == ""))
        .values(analyzer=files.c.instrument_model)
    )
    _update_collections(downgrade=True)
    for table in ("datacollection", "fileindb"):
        with op.batch_alter_table(table) as batch:
            batch.drop_column("instrument_model")
