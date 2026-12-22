import pytest
from sqlmodel import Session, create_engine, select
from pydantic import ValidationError

from api_services.collection_service import build_collection_filters
from api_services.file_service import build_file_filters, update_file_metadata
from constants.stats_constants import ALLOWED_FILE_CLASSIFY_FIELDS
from models.collection_models import CollectionCreate, CollectionPatch
from models.file_models import FileCreate, FileInDB, FilePatch, FilePublic
from models.filter_models import CollectionFilter, FileFilter


def test_old_file_requests_split_only_the_model():
    request = FileCreate(filename="x", analyzer="timsTOF fleX", ionisation_source="DESI")
    assert (request.instrument_model, request.analyzer, request.ionisation_source) == (
        "timsTOF fleX",
        "Q-TOF",
        "DESI",
    )
    assert FilePatch(analyzer="Q Exactive").model_dump(exclude_unset=True) == {
        "instrument_model": "Q Exactive",
        "analyzer": "Orbitrap",
    }
    assert FilePatch(analyzer="custom TOF").model_dump(exclude_unset=True) == {"analyzer": "custom TOF"}


def test_patch_keeps_manual_overrides_and_can_clear_model():
    fields = {"instrument_model": "neofleX", "analyzer": "TOF", "ionisation_source": "LDI"}
    assert FilePatch(**fields).model_dump(exclude_unset=True) == fields
    for model in ("", "my instrument"):
        assert FilePatch(instrument_model=model).model_dump(exclude_unset=True) == {"instrument_model": model}
    for invalid in (None, "x" * 129):
        with pytest.raises(ValidationError):
            FilePatch(instrument_model=invalid)


def test_collection_legacy_and_split_requests():
    request = CollectionCreate(name="x", analyzer=["Q Exactive", "Orbitrap", "custom"])
    assert request.analyzer == ["Orbitrap", "custom"]
    assert request.instrument_model == ["Q Exactive"]
    assert CollectionPatch(instrument_model=[" A ", "A"]).model_dump(exclude_unset=True) == {
        "instrument_model": ["A"]
    }
    assert CollectionPatch(analyzer=["TOF"]).model_dump(exclude_unset=True) == {"analyzer": ["TOF"]}


async def test_instrument_filters_and_stats():
    assert {"instrument_model", "analyzer"} <= ALLOWED_FILE_CLASSIFY_FIELDS
    for request in (
        {"analyzer": ["Q Exactive", "TOF"]},
        {"instrument_model": "Q Exactive", "analyzer": "TOF"},
    ):
        files = build_file_filters(FileFilter(**request))
        collections = await build_collection_filters(None, CollectionFilter(**request))
        for clauses in (files, collections):
            assert len(clauses) == len(request)
            sql = " ".join(map(str, clauses))
            assert "instrument_model" in sql and "analyzer" in sql
            assert (" OR " in sql) == (len(request) == 1)


async def test_instrument_round_trip_and_legacy_filters():
    engine = create_engine("sqlite://")
    FileInDB.__table__.create(engine)
    with Session(engine) as session:
        for name, analyzer in [("a", "timsTOF fleX"), ("b", "SYNAPT XS"), ("c", "TOF")]:
            data = FileCreate(filename=name, analyzer=analyzer, ionisation_source="DESI")
            session.add(FileInDB(**data.model_dump(), path=""))
        session.commit()

        def matches(**filters):
            stmt = (
                select(FileInDB).where(*build_file_filters(FileFilter(**filters))).order_by(FileInDB.filename)
            )
            return session.exec(stmt).all()

        assert [f.filename for f in matches(analyzer=["timsTOF fleX", "TOF"])] == ["a", "c"]
        assert [f.filename for f in matches(analyzer="Q-TOF")] == ["a", "b"]
        (record,) = matches(analyzer="Q-TOF", instrument_model="timsTOF fleX")
        await update_file_metadata(session, record, FilePatch(analyzer="custom"))
        session.commit()
        public = FilePublic.model_validate(record)
        assert (public.instrument_model, public.analyzer, public.ionisation_source) == (
            "timsTOF fleX",
            "custom",
            "DESI",
        )
