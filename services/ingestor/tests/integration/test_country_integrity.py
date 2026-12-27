import psycopg
import pytest

from ingestor.repository.admission import admit_run
from ingestor.repository.migrate import apply_migrations, load_migrations, rollback_migration
from tests.helpers import must

from .conftest import ROOT


def test_country_enforcement_sweeps_old_rows_and_rejects_invalid_writes(
    migration_db: psycopg.Connection,
) -> None:
    db = migration_db
    migrations = load_migrations(ROOT)
    apply_migrations(db, migrations[:13])
    run = admit_run(db, ("victory",))
    db.execute(
        "INSERT INTO public.products (chain_id,item_code,item_price,sample_count,run_id) "
        "VALUES ('victory','existing','10.50',2,%s)",
        (run.id,),
    )
    assert apply_migrations(db, migrations) == ("014", "015")
    assert db.execute(
        "SELECT item_price,sample_count,country_code FROM public.products"
    ).fetchone() == (
        "10.50",
        2,
        "IL",
    )
    insert = (
        "INSERT INTO public.products (chain_id,item_code,sample_count,run_id,country_code) "
        "VALUES ('victory',%s,1,%s,%s)"
    )
    with pytest.raises(psycopg.errors.NotNullViolation):
        db.execute(insert, ("next", run.id, None))
    with pytest.raises(psycopg.errors.ForeignKeyViolation):
        db.execute(insert, ("next", run.id, "ES"))
    with pytest.raises(psycopg.errors.CheckViolation):
        db.execute(
            "INSERT INTO public.chains(id,display_name,country_code) VALUES ('new','New','es')"
        )
    with pytest.raises(psycopg.errors.NotNullViolation):
        db.execute("INSERT INTO public.chains(id,display_name) VALUES ('new','New')")
    db.execute(insert, ("next", run.id, "IL"))

    rollback_migration(db, migrations, version="015")
    rollback_migration(db, migrations, version="014")
    db.execute(insert, ("old-writer", run.id, None))
    assert db.execute(
        "SELECT count(*) FROM public.products WHERE country_code='IL'"
    ).fetchone() == (2,)


def test_country_enforcement_reports_conflicts_without_rewriting_them(
    migration_db: psycopg.Connection,
) -> None:
    db = migration_db
    migrations = load_migrations(ROOT)
    apply_migrations(db, migrations[:13])
    run = admit_run(db, ("victory",))
    db.execute(
        "INSERT INTO public.products (chain_id,item_code,sample_count,run_id,country_code) "
        "VALUES ('victory','conflict',1,%s,'ES'), ('victory','legacy',1,%s,NULL)",
        (run.id, run.id),
    )
    with pytest.raises(psycopg.errors.RaiseException, match="INVALID_CATALOG_COUNTRIES") as error:
        apply_migrations(db, migrations)

    assert '"victory": 1' in must(error.value.diag.message_detail)
    assert db.execute("SELECT country_code FROM public.products ORDER BY item_code").fetchall() == [
        ("ES",),
        (None,),
    ]
