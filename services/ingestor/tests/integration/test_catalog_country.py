from pathlib import Path

import psycopg
import pytest
from psycopg import sql

from ingestor.repository.admission import admit_run
from ingestor.repository.migrate import apply_migrations, load_migrations, rollback_migration
from tests.helpers import must

ROOT = Path(__file__).resolve().parents[4]


def test_country_expansion_preserves_legacy_writes_ready_ids_and_grants(
    migration_db: psycopg.Connection,
) -> None:
    db = migration_db
    migrations = load_migrations(ROOT)[:12]
    apply_migrations(db, migrations[:11])
    run = admit_run(db, ("victory",))
    insert = (
        "INSERT INTO public.products (chain_id,item_code,item_price,sample_count,run_id) "
        "VALUES ('victory',%s,'10.50',2,%s)"
    )
    db.execute(insert, ("01", run.id))
    document_id = must(
        db.execute(
            "INSERT INTO public.product_embedding_revisions "
            "(chain_id,item_code,passage,fingerprint,status) "
            "VALUES ('victory','01','Milk',repeat('0',64),'ready') RETURNING document_id"
        ).fetchone()
    )[0]

    assert apply_migrations(db, migrations) == ("012",)
    assert db.execute("SELECT DISTINCT country_code FROM public.chains").fetchall() == [("IL",)]
    with db.transaction():
        db.execute("SET LOCAL ROLE supermarket_ingestor")
        db.execute(insert, ("02", run.id))
    assert db.execute("SELECT country_code FROM public.products ORDER BY item_code").fetchall() == [
        (None,),
        (None,),
    ]

    batch = (ROOT / "db/backfill/catalog_country_batch.sql").read_bytes()
    with psycopg.connect(db.info.dsn) as refresh:
        refresh.execute("SELECT 1 FROM public.products WHERE item_code='01' FOR UPDATE")
        assert db.execute(batch).fetchone() == (1,)
        assert db.execute(
            "SELECT country_code FROM public.products WHERE item_code='01'"
        ).fetchone() == (None,)
    db.execute(insert, ("03", run.id))
    assert db.execute(batch).fetchone() == (2,)
    assert db.execute(batch).fetchone() == (0,)
    for role in ("supermarket_search", "supermarket_ingestor"):
        with db.transaction():
            db.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(role)))
            assert db.execute("SELECT * FROM public.ready_product_embeddings").fetchall() == [
                (document_id, "victory", "01", "IL")
            ]

    rollback_migration(db, migrations, version="012")
    with db.transaction():
        db.execute("SET LOCAL ROLE supermarket_search")
        assert db.execute("SELECT * FROM public.ready_product_embeddings").fetchall() == [
            (document_id, "victory", "01")
        ]
    assert db.execute(
        "SELECT DISTINCT item_price,sample_count FROM public.products"
    ).fetchall() == [("10.50", 2)]


def test_country_expansion_reports_unknown_chains_and_rolls_back(
    migration_db: psycopg.Connection,
) -> None:
    db = migration_db
    migrations = load_migrations(ROOT)[:12]
    apply_migrations(db, migrations[:11])
    db.execute("INSERT INTO public.chains(id,display_name) VALUES ('unmapped','Unmapped market')")

    with pytest.raises(psycopg.errors.RaiseException, match="UNMAPPED_CATALOG_CHAINS") as error:
        apply_migrations(db, migrations)

    assert '"unmapped": 0' in must(error.value.diag.message_detail)
    assert (
        db.execute(
            "SELECT column_name FROM information_schema.columns WHERE table_schema='public' "
            "AND table_name='chains' AND column_name='country_code'"
        ).fetchall()
        == []
    )
