from contextlib import closing
from pathlib import Path

import psycopg
import pytest
from psycopg.errors import InsufficientPrivilege

from ingestor.cli import main
from ingestor.repository import embeddings
from ingestor.repository.admission import admit_run
from ingestor.repository.embeddings import claim_due, enroll_pilot, reconcile
from ingestor.repository.migrate import apply_migrations, load_migrations, rollback_migration

ROOT = Path(__file__).resolve().parents[4]


class _Capture:
    def __init__(self):
        self.records = []

    def write(self, record):
        self.records.append(record)

    def flush(self):
        pass


def _run_backfill(db, *args):
    capture = _Capture()

    def connect():
        connection = psycopg.connect(db.info.dsn, autocommit=True)
        connection.execute("SET ROLE supermarket_ingestor")
        return closing(connection)

    code = main(
        ["embeddings-backfill", *args],
        env={"DATABASE_URL": "postgresql://worker@db.test/catalog"},
        connection_factory=connect,
        transport=capture,
    )
    return code, capture.records


def _backfill_finished(records):
    return next(
        record for record in reversed(records) if record["event"] == "embeddings.backfill_finished"
    )


def _seed_products(db, chain_codes):
    run = admit_run(db, tuple(chain_codes))
    for chain, codes in chain_codes.items():
        for code in codes:
            db.execute(
                "INSERT INTO public.products "
                "(chain_id,item_code,item_name,quantity,unit_qty,sample_count,run_id,country_code) "
                "VALUES (%s,%s,%s,'1','L',1,%s,'IL')",
                (chain, code, f"Product {code}", run.id),
            )


def _expire_claims(db, *document_ids):
    db.execute(
        "UPDATE public.product_embedding_revisions "
        "SET lease_expires_at=clock_timestamp() - interval '1 second' "
        "WHERE document_id=ANY(%s)",
        (list(document_ids),),
    )


def test_cleanup_migration_only_allows_worker_to_remove_safe_retired_revisions(migration_db):
    db = migration_db
    migrations = load_migrations(ROOT)
    apply_migrations(db, migrations[:8])
    run = admit_run(db, ("victory",))
    db.execute(
        "INSERT INTO public.products (chain_id,item_code,item_name,sample_count,run_id) "
        "VALUES ('victory','01','Milk',1,%s)",
        (run.id,),
    )
    db.execute(
        "INSERT INTO public.product_embedding_revisions "
        "(chain_id,item_code,passage,fingerprint,is_current,status) VALUES "
        "('victory','01','First',repeat('0',64),false,'pending'),"
        "('victory','02','Uncertain',repeat('0',64),false,'pending'),"
        "('victory','01','Milk',repeat('0',64),true,'ready')"
    )
    retired, uncertain, current = [
        row[0]
        for row in db.execute(
            "SELECT document_id FROM public.product_embedding_revisions ORDER BY document_id"
        )
    ]
    assert apply_migrations(db, migrations[:9]) == ("009",)
    db.execute(
        "UPDATE public.product_embedding_revisions SET vector_write_unresolved=true "
        "WHERE document_id=%s",
        (uncertain,),
    )

    with db.transaction():
        db.execute("SET LOCAL ROLE supermarket_search")
        assert db.execute("SELECT document_id FROM public.ready_product_embeddings").fetchall() == [
            (current,)
        ]
        with pytest.raises(InsufficientPrivilege), db.transaction():
            embeddings.delete_retired_revision(db, retired)

    with db.transaction():
        db.execute("SET LOCAL ROLE supermarket_ingestor")
        with pytest.raises(InsufficientPrivilege), db.transaction():
            db.execute(
                "DELETE FROM public.product_embedding_revisions WHERE document_id=%s", (retired,)
            )
        assert not embeddings.delete_retired_revision(db, current)
        assert not embeddings.delete_retired_revision(db, uncertain)
        assert embeddings.delete_retired_revision(db, retired)
        assert not embeddings.delete_retired_revision(db, retired)

    with pytest.raises(psycopg.errors.RaiseException, match="UNRESOLVED_VECTOR_WRITES"):
        rollback_migration(db, migrations, version="009")
    db.execute(
        "UPDATE public.product_embedding_revisions SET vector_write_unresolved=false "
        "WHERE document_id=%s",
        (uncertain,),
    )
    rollback_migration(db, migrations, version="009")
    assert db.execute(
        "SELECT to_regprocedure('public.delete_retired_embedding_revision(bigint)')"
    ).fetchone() == (None,)
    assert db.execute("SELECT document_id FROM public.ready_product_embeddings").fetchall() == [
        (current,)
    ]


def test_pilot_requires_a_duplicate_and_can_claim_only_its_cohort(migration_db):
    db = migration_db
    apply_migrations(db, load_migrations(ROOT))
    run = admit_run(db, ("victory",))
    db.execute(
        "INSERT INTO public.products "
        "(chain_id,item_code,item_name,sample_count,run_id,country_code) "
        "VALUES ('victory','01','Milk',1,%s,'IL')",
        (run.id,),
    )
    with pytest.raises(ValueError, match="COHORT_UNAVAILABLE"):
        enroll_pilot(db)
    db.execute(
        "INSERT INTO public.products "
        "(chain_id,item_code,item_name,sample_count,run_id,country_code) "
        "VALUES ('victory','02',' Milk ',1,%s,'IL'),('victory','03',' ',1,%s,'IL')",
        (run.id, run.id),
    )
    cohort, pair = enroll_pilot(db)
    assert len(cohort) == 2
    assert set(cohort) == set(pair)
    with pytest.raises(ValueError, match="QUEUE_NOT_EMPTY"):
        enroll_pilot(db)
    with db.transaction():
        reconcile(db, "victory", {"04": "Bread"})
    jobs = claim_due(db, 64, document_ids=cohort)
    assert {job.document_id for job in jobs} == set(cohort)
    assert [job.passage for job in jobs] == ["Milk", "Milk"]
    assert [job.passage for job in claim_due(db, 64)] == ["Bread"]


def test_begin_vector_writes_marks_only_current_live_claims_and_commits(migration_db):
    db = migration_db
    apply_migrations(db, load_migrations(ROOT))
    passages = {code: code for code in ("live", "expired", "reclaimed", "retired")}
    reconcile(db, "victory", passages)
    jobs = {job.passage: job for job in claim_due(db, 10)}
    expired_id = jobs["expired"].document_id
    reclaimed_id = jobs["reclaimed"].document_id
    _expire_claims(db, expired_id, reclaimed_id)
    (new_claim,) = claim_due(db, 1, document_ids=(reclaimed_id,))
    assert new_claim.token != jobs["reclaimed"].token
    reconcile(db, "victory", {"retired": "Replacement"})

    live_id = jobs["live"].document_id
    with psycopg.connect(db.info.dsn, autocommit=True) as worker:
        worker.execute("SET ROLE supermarket_ingestor")
        batch = sorted(jobs.values(), key=lambda job: job.document_id, reverse=True)
        assert embeddings.begin_vector_writes(worker, batch) == {live_id: False}

    assert db.execute(
        "SELECT document_id FROM public.product_embedding_revisions WHERE vector_write_unresolved"
    ).fetchall() == [(live_id,)]


def test_finish_vector_writes_preserves_prior_markers_and_only_finishes_live_successes(
    migration_db,
):
    db = migration_db
    apply_migrations(db, load_migrations(ROOT))
    passages = {
        code: code for code in ("fresh", "ambiguous", "expired", "reclaimed", "unconfirmed")
    }
    reconcile(db, "victory", passages)
    jobs = {job.passage: job for job in claim_due(db, 10)}

    def states():
        return {
            code: (status, unresolved, token, expires_at)
            for code, status, unresolved, token, expires_at in db.execute(
                "SELECT item_code, status, vector_write_unresolved, lease_token, lease_expires_at "
                "FROM public.product_embedding_revisions"
            )
        }

    ambiguous = jobs["ambiguous"]
    with psycopg.connect(db.info.dsn, autocommit=True) as first_worker:
        first_worker.execute("SET ROLE supermarket_ingestor")
        assert embeddings.begin_vector_writes(first_worker, (ambiguous,)) == {
            ambiguous.document_id: False
        }
    _expire_claims(db, ambiguous.document_id)
    (jobs["ambiguous"],) = claim_due(db, 1, document_ids=(ambiguous.document_id,))

    with psycopg.connect(db.info.dsn, autocommit=True) as worker:
        worker.execute("SET ROLE supermarket_ingestor")
        batch = sorted(jobs.values(), key=lambda job: job.document_id, reverse=True)
        prior_unresolved = embeddings.begin_vector_writes(worker, batch)
        assert prior_unresolved == {
            job.document_id: code == "ambiguous" for code, job in jobs.items()
        }

        expired_id = jobs["expired"].document_id
        reclaimed_id = jobs["reclaimed"].document_id
        _expire_claims(db, expired_id, reclaimed_id)
        (replacement,) = claim_due(db, 1, document_ids=(reclaimed_id,))
        assert replacement.token != jobs["reclaimed"].token

        before = states()
        assert all(
            status == "pending" and unresolved and token is not None
            for status, unresolved, token, _ in before.values()
        )
        successes = [job for job in batch if job != jobs["unconfirmed"]]
        assert embeddings.finish_vector_writes(worker, successes, prior_unresolved) == (2, 2)

    assert states() == {
        **before,
        "fresh": ("ready", False, None, None),
        "ambiguous": ("ready", True, None, None),
    }


def test_product_revisions_and_migration_preserve_catalog_contract(migration_db):
    db = migration_db
    migrations = load_migrations(ROOT)[:11]
    apply_migrations(db, migrations[:6])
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
    assert apply_migrations(db, migrations) == ("007", "008", "009", "010", "011")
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
    for version in ("011", "010", "009", "008", "007"):
        rollback_migration(db, migrations, version=version)
    assert db.execute("SELECT to_regclass('public.ready_product_embeddings')").fetchone() == (None,)
    assert db.execute("SELECT to_regclass('public.product_embedding_revisions')").fetchone() == (
        None,
    )
    assert catalog() == original


def test_backfill_resumes_and_restarts_without_reembedding_ready_rows(migration_db):
    from ingestor.repository.embeddings import BackfillPage, backfill_page, queue_counts

    db = migration_db
    migrations = load_migrations(ROOT)[:12]
    apply_migrations(db, migrations[:11])
    run = admit_run(db, ("victory", "rami-levy"))
    db.execute(
        "INSERT INTO public.products (chain_id,item_code,item_name,quantity,unit_qty,"
        "sample_count,run_id) VALUES "
        "('rami-levy','001','Milk','01.50','L',1,%s),"
        "('victory','002','   ','1','L',1,%s),"
        "('victory','003','Milk','01.50','L',1,%s)",
        (run.id, run.id, run.id),
    )
    apply_migrations(db, migrations)

    with db.transaction():
        db.execute(
            "CREATE FUNCTION public.block_cursor() RETURNS trigger LANGUAGE plpgsql "
            "AS $$ BEGIN RAISE EXCEPTION 'fixture cursor failure'; END $$"
        )
        db.execute(
            "CREATE TRIGGER block_cursor BEFORE UPDATE ON public.product_embedding_backfill "
            "FOR EACH ROW EXECUTE FUNCTION public.block_cursor()"
        )
    with pytest.raises(psycopg.errors.RaiseException, match="fixture cursor failure"):
        backfill_page(db, 1)
    assert queue_counts(db)["pending"] == 0
    db.execute("DROP TRIGGER block_cursor ON public.product_embedding_backfill")

    with psycopg.connect(db.info.dsn, autocommit=True) as first:
        first.execute("SET ROLE supermarket_ingestor")
        assert backfill_page(first, 1) == BackfillPage(1, 1, 1)

    with psycopg.connect(db.info.dsn, autocommit=True) as resumed:
        resumed.execute("SET ROLE supermarket_ingestor")
        assert backfill_page(resumed, 1) == BackfillPage(1, 0, 0)
        assert backfill_page(resumed, 1) == BackfillPage(1, 1, 1)
        assert backfill_page(resumed, 1).complete
        assert backfill_page(resumed, 1).complete
        resumed.execute("UPDATE public.product_embedding_revisions SET status='ready'")
        assert queue_counts(resumed) == {"pending": 0, "ready": 2, "failed": 0, "superseded": 0}
        assert backfill_page(resumed, 3, restart=True) == BackfillPage(1, 1, 0)
        assert backfill_page(resumed, 3) == BackfillPage(2, 1, 0)
        assert claim_due(resumed, 16) == ()
    rollback_migration(db, migrations, version="012")
    rollback_migration(db, migrations, version="011")
    rollback_migration(db, migrations, version="010")
    rollback_migration(db, migrations, version="009")
    rollback_migration(db, migrations, version="008")
    assert db.execute("SELECT to_regclass('public.product_embedding_backfill')").fetchone() == (
        None,
    )
    assert queue_counts(db)["ready"] == 2


def test_contract_migration_preserves_legacy_revisions_and_blocks_lossy_rollback(migration_db):
    from dataclasses import replace

    from ingestor.embeddings.text import CONTRACT, fingerprint

    db = migration_db
    migrations = load_migrations(ROOT)
    apply_migrations(db, migrations[:9])
    legacy_id = db.execute(
        "INSERT INTO public.product_embedding_revisions (chain_id,item_code,passage,fingerprint) "
        "VALUES ('victory','01','Milk',%s) RETURNING document_id",
        (fingerprint("Milk"),),
    ).fetchone()[0]
    assert apply_migrations(db, migrations[:10]) == ("010",)
    assert db.execute(
        "SELECT contract FROM public.product_embedding_revisions WHERE document_id=%s",
        (legacy_id,),
    ).fetchone() == (None,)

    custom = replace(CONTRACT, revision=2)
    assert reconcile(db, "victory", {"02": "Cream"}, contract=custom) == 1
    with pytest.raises(psycopg.errors.RaiseException, match="CUSTOM_EMBEDDING_CONTRACTS_PRESENT"):
        rollback_migration(db, migrations, version="010")
    assert apply_migrations(db, migrations[:14]) == ("011", "012", "013", "014")
    legacy_job, custom_job = sorted(claim_due(db, 10), key=lambda job: job.document_id)
    assert legacy_job.document_id == legacy_id
    assert legacy_job.contract == CONTRACT
    assert custom_job.contract == custom
    assert apply_migrations(db, migrations) == ("015",)
    assert claim_due(db, 10) == ()


def test_backfill_all_resumes_saved_cursor_beyond_default_pages(migration_db):
    db = migration_db
    apply_migrations(db, load_migrations(ROOT))
    _seed_products(db, {"victory": [f"{number:02d}" for number in range(1, 8)]})

    code, records = _run_backfill(db, "--page-size", "1")
    assert code == 0
    assert db.execute(
        "SELECT count(*) FROM public.product_embedding_revisions WHERE is_current"
    ).fetchone() == (4,)
    assert db.execute(
        "SELECT chain_id,item_code,complete FROM public.product_embedding_backfill"
    ).fetchone() == ("victory", "04", False)
    first = _backfill_finished(records)["fields"]
    assert first["scanned_count"] == 4
    assert first["complete"] is False

    code, records = _run_backfill(db, "--all", "--page-size", "1")
    assert code == 0
    assert db.execute(
        "SELECT count(*) FROM public.product_embedding_revisions WHERE is_current"
    ).fetchone() == (7,)
    assert db.execute(
        "SELECT chain_id,item_code,complete FROM public.product_embedding_backfill"
    ).fetchone() == (None, None, True)
    resumed = _backfill_finished(records)["fields"]
    assert resumed["scanned_count"] == 3
    assert resumed["complete"] is True


def test_backfill_all_completes_empty_scope_without_spinning(migration_db):
    db = migration_db
    apply_migrations(db, load_migrations(ROOT))

    code, records = _run_backfill(db, "--all", "--page-size", "1")
    assert code == 0
    assert db.execute(
        "SELECT chain_id,item_code,complete FROM public.product_embedding_backfill"
    ).fetchone() == (None, None, True)
    finished = _backfill_finished(records)["fields"]
    assert finished["scanned_count"] == 0
    assert finished["complete"] is True


def test_backfill_all_skips_already_complete_scope(migration_db):
    db = migration_db
    apply_migrations(db, load_migrations(ROOT))
    _seed_products(db, {"victory": ["01", "02"]})
    assert _run_backfill(db, "--all", "--page-size", "1")[0] == 0
    before = db.execute(
        "SELECT document_id,item_code FROM public.product_embedding_revisions ORDER BY item_code"
    ).fetchall()
    assert len(before) == 2

    code, records = _run_backfill(db, "--all", "--page-size", "1")
    assert code == 0
    finished = _backfill_finished(records)["fields"]
    assert finished["scanned_count"] == 0
    assert finished["complete"] is True
    assert (
        db.execute(
            "SELECT document_id,item_code FROM public.product_embedding_revisions "
            "ORDER BY item_code"
        ).fetchall()
        == before
    )
    assert db.execute(
        "SELECT chain_id,item_code,complete FROM public.product_embedding_backfill"
    ).fetchone() == (None, None, True)


def test_backfill_all_conflicts_with_pages():
    with pytest.raises(SystemExit) as exit_info:
        main(["embeddings-backfill", "--all", "--pages", "1"], env={})
    assert exit_info.value.code == 2
