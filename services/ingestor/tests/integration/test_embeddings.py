from pathlib import Path

import pytest
from psycopg.errors import InsufficientPrivilege

from ingestor.repository.admission import admit_run
from ingestor.repository.embeddings import reconcile
from ingestor.repository.migrate import apply_migrations, load_migrations, rollback_migration

ROOT = Path(__file__).resolve().parents[4]


def test_product_revisions_and_migration_preserve_catalog_contract(migration_db):
    db = migration_db
    migrations = load_migrations(ROOT)
    apply_migrations(db, migrations[:-1])
    run = admit_run(db, ("victory", "rami-levy"))
    db.execute(
        "INSERT INTO public.products (chain_id,item_code,item_name,item_price,sample_count,run_id) "
        "VALUES ('victory','001','Milk','10',1,%s),('rami-levy','001','Milk','11',1,%s)",
        (run.id, run.id),
    )

    def catalog():
        cursor = db.execute("SELECT * FROM public.products ORDER BY chain_id")
        return tuple(column.name for column in cursor.description), cursor.fetchall()

    original = catalog()
    assert apply_migrations(db, migrations) == ("007",)
    assert catalog() == original

    with db.transaction():
        db.execute("SET LOCAL ROLE supermarket_ingestor")
        reconcile(db, "victory", {"001": "Milk"})
        reconcile(db, "rami-levy", {"001": "Milk"})
        db.execute("UPDATE public.product_embedding_revisions SET status='ready'")

    with db.transaction():
        db.execute("SET LOCAL ROLE supermarket_search")
        first, second = db.execute(
            "SELECT document_id, chain_id, item_code FROM public.ready_product_embeddings "
            "ORDER BY chain_id"
        ).fetchall()
        assert first[1:] == ("rami-levy", "001")
        assert second[1:] == ("victory", "001")
        assert first[0] != second[0]
        with (
            pytest.raises(InsufficientPrivilege),
            db.transaction(),
        ):
            db.execute("SELECT passage FROM public.product_embedding_revisions")

    with db.transaction():
        reconcile(db, "victory", {"001": "Milk"})
        assert db.execute("SELECT count(*) FROM public.product_embedding_revisions").fetchone() == (
            2,
        )
        reconcile(db, "victory", {"001": "Whole milk"})

    assert db.execute("SELECT * FROM public.ready_product_embeddings").fetchall() == [first]
    revisions = db.execute(
        "SELECT document_id, is_current, status FROM public.product_embedding_revisions "
        "WHERE chain_id='victory' ORDER BY document_id"
    ).fetchall()
    old, new = revisions
    assert old == (second[0], False, "ready")
    assert new[0] not in (first[0], second[0])
    assert new[1:] == (True, "pending")
    rollback_migration(db, migrations, version="007")
    assert db.execute("SELECT to_regclass('public.ready_product_embeddings')").fetchone() == (None,)
    assert db.execute("SELECT to_regclass('public.product_embedding_revisions')").fetchone() == (
        None,
    )
    assert catalog() == original
