import json

from alembic import command
from sqlalchemy import create_engine, inspect, text

from database.migration_config import get_alembic_config


def _insert(conn, table, **values):
    columns = inspect(conn).get_columns(table)
    for c in columns:
        if c["primary_key"] or c["nullable"]:
            continue
        kind = c["type"].python_type
        values.setdefault(
            c["name"], "[]" if kind in (list, dict) else 0 if kind in (bool, int, float) else "x"
        )
    names = ", ".join(f"`{name}`" for name in values)
    params = ", ".join(f":{name}" for name in values)
    conn.execute(text(f"INSERT INTO {table} ({names}) VALUES ({params})"), values)


def test_split_legacy_analyzers_preserves_source_and_unknowns():
    config = get_alembic_config()
    with create_engine("sqlite://").begin() as conn:
        config.attributes["connection"] = conn
        command.upgrade(config, "d3f8a2c61b47")
        for i, value in enumerate(["timsTOF fleX", "Orbitrap", "custom TOF", "", " Q EXACTIVE HF "]):
            _insert(conn, "fileindb", public_id=f"file{i}", analyzer=value, ionisation_source="DESI")
        _insert(
            conn,
            "datacollection",
            public_id="c1",
            analyzer=json.dumps(["Q Exactive", "Orbitrap", "timsTOF fleX", "custom TOF"]),
        )
        _insert(conn, "datacollection", public_id="c2", analyzer="[]")
        command.upgrade(config, "e24a9b6d81cf")
        assert conn.execute(
            text("SELECT instrument_model, analyzer, ionisation_source FROM fileindb ORDER BY file_id")
        ).all() == [
            ("timsTOF fleX", "Q-TOF", "DESI"),
            ("", "Orbitrap", "DESI"),
            ("", "custom TOF", "DESI"),
            ("", "", "DESI"),
            ("Q Exactive HF", "Orbitrap", "DESI"),
        ]
        rows = conn.execute(text("SELECT instrument_model, analyzer FROM datacollection ORDER BY id"))
        assert [(json.loads(m), json.loads(a)) for m, a in rows] == [
            (["Q Exactive", "timsTOF fleX"], ["Orbitrap", "Q-TOF", "custom TOF"]),
            ([], []),
        ]
        command.downgrade(config, "d3f8a2c61b47")
        assert conn.execute(text("SELECT analyzer FROM fileindb ORDER BY file_id")).scalars().all() == [
            "timsTOF fleX",
            "Orbitrap",
            "custom TOF",
            "",
            "Q Exactive HF",
        ]
