import io
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from time import sleep
from typing import LiteralString
from uuid import uuid4

import httpx
import psycopg
import pytest
from psycopg.rows import TupleRow

from ingestor.collection import ChainCollection
from ingestor.logging import create_logger
from ingestor.logging.transports import ConsoleTransport
from ingestor.providers.types import BranchIdentity
from ingestor.repository.admission import admit_run
from ingestor.repository.migrate import apply_migrations, load_migrations
from ingestor.repository.ownership import claim_run, heartbeat
from ingestor.repository.publication import PublicationError, publish_collection
from ingestor.runs.ownership import LeaseGuard, OwnershipError, RunOwnership
from ingestor.xml_items import XmlAggregation, XmlCatalog, aggregate_xml_catalogs
from tests.helpers import must

from .conftest import ROOT

SOURCE_TIME = datetime(2026, 10, 29, 6, tzinfo=UTC)


def test_supplied_keshet_item_round_trips_through_publication(
    publication_db: psycopg.Connection,
) -> None:
    from ingestor.xml_items import parse_xml_catalog

    branch = BranchIdentity("keshet-teamim", "001", "001")
    xml = (ROOT / "services/ingestor/tests/fixtures/keshet_item.xml").read_bytes()
    catalog = parse_xml_catalog(
        xml, branch=branch, expected_source_chain_id="7290000000000", published_at=SOURCE_TIME
    )
    result = aggregate_xml_catalogs([catalog], chain_id="keshet-teamim")
    owner = owner_for(publication_db, ("keshet-teamim",))
    publication_db.execute("SET ROLE supermarket_ingestor")
    assert publish_collection(
        publication_db, owner, ChainCollection(result, (branch,), (branch,), 0)
    )
    row = publication_db.execute(
        "SELECT quantity,unit_qty,qty_in_package,unit_of_measure,unit_of_measure_price,"
        "price_update_time,manufacture_item_description,item_price,item_status,name_tokens "
        "FROM public.products WHERE item_code='7290119371129'"
    ).fetchone()
    assert row == (
        "60.00",
        "גרם",
        "12",
        "100 גרם",
        "21.50",
        "2024-03-14T12:55:50.000",
        "חטיף חלבון פרו שוקולד לבן עוגיות 60 גר",
        "12.90",
        "",
        ["חטיף", "חלבון", "פרו", "שוקול"],
    )


def collection(
    *codes: str,
    chain_id: str = "victory",
    source_time: datetime = SOURCE_TIME,
    successes: int = 1,
) -> ChainCollection:
    branches = tuple(BranchIdentity(chain_id, "001", str(i)) for i in range(successes))
    catalogs = tuple(
        XmlCatalog(
            branch,
            "7290000000000",
            source_time,
            tuple(
                {
                    "item_code": code,
                    "item_name": "Example",
                    "item_price": "12.3456",
                    "quantity": "60",
                    "unit_qty": "ml",
                    "b_is_weighted": "0",
                }
                for code in codes
            ),
        )
        for branch in branches
    )
    result = aggregate_xml_catalogs(catalogs, chain_id=chain_id)
    return ChainCollection(result, branches, branches, 0)


@pytest.fixture
def publication_db(migration_db: psycopg.Connection) -> psycopg.Connection:
    apply_migrations(migration_db, load_migrations(ROOT))
    return migration_db


def owner_for(
    connection: psycopg.Connection, chains: tuple[str, ...] = ("victory",)
) -> RunOwnership:
    run = admit_run(connection, chains)
    return must(claim_run(connection, run.id, "12345:1"))


def snapshot(connection: psycopg.Connection) -> tuple[list[TupleRow], ...]:
    queries: tuple[LiteralString, ...] = (
        "SELECT * FROM public.products ORDER BY chain_id,item_code",
        "SELECT * FROM public.chains ORDER BY id",
        "SELECT * FROM public.refresh_run_chains ORDER BY run_id,chain_id",
        "SELECT * FROM public.chain_leases ORDER BY chain_id",
        "SELECT * FROM public.product_embedding_revisions ORDER BY document_id",
    )
    return tuple(connection.execute(query).fetchall() for query in queries)


def test_one_branch_publication_commits_catalog_metadata_and_outcome(
    publication_db: psycopg.Connection,
) -> None:
    owner = owner_for(publication_db)
    publication_db.execute("SET ROLE supermarket_ingestor")
    assert publish_collection(publication_db, owner, collection("001234", "other"))
    assert publication_db.execute(
        "SELECT item_code,item_price,sample_count,quantity,unit_qty,run_id "
        "FROM public.products ORDER BY item_code"
    ).fetchall() == [(code, "12.3456", 1, "60", "ml", owner.run_id) for code in ("001234", "other")]
    assert publication_db.execute(
        "SELECT current_run_id,product_count,source_updated_at,catalog_updated_at>SOURCE_TIME "
        "FROM public.chains CROSS JOIN (SELECT %s::timestamptz AS SOURCE_TIME) t "
        "WHERE id='victory'",
        (SOURCE_TIME,),
    ).fetchone() == (owner.run_id, 2, SOURCE_TIME, True)
    assert publication_db.execute(
        "SELECT status,attempt_count,successful_branch_count,product_count,invalid_row_count,"
        "started_at IS NOT NULL,finished_at IS NOT NULL FROM public.refresh_run_chains"
    ).fetchone() == ("SUCCEEDED", 1, 1, 2, 0, True, True)
    assert publication_db.execute("SELECT count(*) FROM public.chain_leases").fetchone() == (0,)


def test_success_removes_absent_products_and_preserves_other_chain(
    publication_db: psycopg.Connection,
) -> None:
    owner = owner_for(publication_db, ("victory", "osher-ad"))
    publish_collection(publication_db, owner, collection("keep", "remove"))
    publish_collection(publication_db, owner, collection("untouched", chain_id="osher-ad"))
    next_owner = owner_for(publication_db)
    publish_collection(publication_db, next_owner, collection("keep", "new"))
    assert publication_db.execute(
        "SELECT chain_id,item_code FROM public.products ORDER BY chain_id,item_code"
    ).fetchall() == [("osher-ad", "untouched"), ("victory", "keep"), ("victory", "new")]


@pytest.mark.parametrize("no_branches", [True, False])
def test_unpublishable_result_preserves_catalog_and_records_failed_chain(
    publication_db: psycopg.Connection, no_branches: bool
) -> None:
    old_owner = owner_for(publication_db)
    publish_collection(publication_db, old_owner, collection("keep"))
    old = snapshot(publication_db)[:2]
    owner = owner_for(publication_db)
    result = collection(successes=0) if no_branches else collection("discarded")
    if no_branches:
        result = replace(
            result,
            attempted_branches=tuple(BranchIdentity("victory", "001", str(i)) for i in range(9)),
            failed_attempt_count=9,
        )
    else:
        assert isinstance(result.aggregation, XmlAggregation)
        result = replace(
            result, aggregation=replace(result.aggregation, products=(), conflict_count=1)
        )
    assert not publish_collection(publication_db, owner, result)
    assert snapshot(publication_db)[:2] == old
    assert publication_db.execute(
        "SELECT status,error_code,product_count FROM public.refresh_run_chains WHERE run_id=%s",
        (owner.run_id,),
    ).fetchone() == (
        "FAILED",
        "NO_SUCCESSFUL_BRANCHES" if no_branches else "NO_PUBLISHABLE_PRODUCTS",
        0,
    )
    assert heartbeat(publication_db, owner) == 0


@pytest.mark.parametrize("fault", ["insert", "metadata", "expire_during_insert"])
def test_mid_transaction_failures_roll_back_catalog_outcome_and_lease(
    publication_db: psycopg.Connection, fault: str
) -> None:
    old_owner = owner_for(publication_db)
    publish_collection(publication_db, old_owner, collection("old"))
    owner = owner_for(publication_db)
    before = snapshot(publication_db)
    if fault == "expire_during_insert":
        publication_db.execute(
            "CREATE FUNCTION public.inject_failure() RETURNS trigger "
            "LANGUAGE plpgsql AS $$ BEGIN "
            "UPDATE public.chain_leases SET heartbeat_at=clock_timestamp()-interval '2 hours',"
            " expires_at=clock_timestamp()-interval '1 hour' "
            "WHERE chain_id=NEW.chain_id; RETURN NEW; END $$"
        )
        publication_db.execute(
            "CREATE TRIGGER inject_failure BEFORE INSERT ON public.products "
            "FOR EACH ROW EXECUTE FUNCTION public.inject_failure()"
        )
    elif fault == "metadata":
        publication_db.execute(
            "CREATE FUNCTION public.inject_failure() RETURNS trigger "
            "LANGUAGE plpgsql AS $$ BEGIN "
            "RAISE EXCEPTION 'synthetic-private-database-detail'; END $$"
        )
        publication_db.execute(
            "CREATE TRIGGER inject_failure BEFORE UPDATE ON public.chains "
            "FOR EACH ROW EXECUTE FUNCTION public.inject_failure()"
        )
    else:
        publication_db.execute(
            "CREATE FUNCTION public.inject_failure() RETURNS trigger "
            "LANGUAGE plpgsql AS $$ BEGIN "
            "RAISE EXCEPTION 'synthetic-private-database-detail'; END $$"
        )
        publication_db.execute(
            "CREATE TRIGGER inject_failure BEFORE INSERT ON public.products "
            "FOR EACH ROW EXECUTE FUNCTION public.inject_failure()"
        )
    stream = io.StringIO()
    with pytest.raises(OwnershipError if fault == "expire_during_insert" else psycopg.Error):
        publish_collection(
            publication_db,
            owner,
            collection("new"),
            logger=create_logger(transport=ConsoleTransport(stream)),
        )
    assert snapshot(publication_db) == before
    assert "synthetic-private" not in stream.getvalue()
    assert "publication.failed" in stream.getvalue()


@pytest.mark.parametrize("fault", ["expired", "wrong_token", "deadline", "unauthorized"])
def test_stale_or_unauthorized_owner_cannot_modify_catalog(
    publication_db: psycopg.Connection, fault: str
) -> None:
    owner = owner_for(publication_db)
    if fault == "expired":
        publication_db.execute(
            "UPDATE public.chain_leases SET heartbeat_at=clock_timestamp()-"
            "interval '2 hours',expires_at=clock_timestamp()-interval '1 hour'"
        )
    elif fault == "wrong_token":
        owner = replace(owner, token=uuid4())
    elif fault == "deadline":
        owner = replace(owner, deadline=datetime.now(UTC) - timedelta(seconds=1))
    before = snapshot(publication_db)
    with pytest.raises((OwnershipError, PublicationError)):
        publish_collection(
            publication_db,
            owner,
            collection("new", chain_id="osher-ad" if fault == "unauthorized" else "victory"),
        )
    assert snapshot(publication_db) == before


def test_duplicate_publication_is_rejected_without_overwriting_success(
    publication_db: psycopg.Connection,
) -> None:
    owner = owner_for(publication_db)
    publish_collection(publication_db, owner, collection("original"))
    before = snapshot(publication_db)
    with pytest.raises(PublicationError, match="CHAIN_ALREADY_FINISHED"):
        publish_collection(publication_db, owner, collection("replacement"))
    assert snapshot(publication_db) == before


def test_old_source_watermark_is_not_replaced_with_ingestion_time(
    publication_db: psycopg.Connection,
) -> None:
    owner = owner_for(publication_db)
    earlier = SOURCE_TIME - timedelta(days=20)
    publish_collection(
        publication_db, owner, collection("old-source", source_time=earlier, successes=3)
    )
    assert publication_db.execute(
        "SELECT source_updated_at,catalog_updated_at>%s FROM public.chains WHERE id='victory'",
        (earlier,),
    ).fetchone() == (earlier, True)
    assert publication_db.execute("SELECT sample_count FROM public.products").fetchone() == (3,)


@pytest.mark.parametrize(
    "fault", ["duplicate", "mixed_chain", "bad_field", "missing_code", "bad_attempts"]
)
def test_invalid_collection_fails_without_mutation(
    publication_db: psycopg.Connection, fault: str
) -> None:
    owner = owner_for(publication_db)
    result = collection("new")
    assert isinstance(result.aggregation, XmlAggregation)
    product = result.aggregation.products[0]
    if fault == "bad_attempts":
        result = replace(result, attempted_branches=())
    else:
        bad_field_product = replace(product)
        object.__setattr__(bad_field_product, "fields", {**product.fields, "quantity": 60})
        products = {
            "duplicate": (product, product),
            "mixed_chain": (replace(product, chain_id="osher-ad"),),
            "bad_field": (bad_field_product,),
            "missing_code": (replace(product, fields={**product.fields, "item_code": ""}),),
        }[fault]
        result = replace(result, aggregation=replace(result.aggregation, products=products))
    before = snapshot(publication_db)
    with pytest.raises(PublicationError, match="INVALID_PUBLICATION"):
        publish_collection(publication_db, owner, result)
    assert snapshot(publication_db) == before


@pytest.mark.parametrize("new_published", [False, True])
def test_expired_owner_cannot_overwrite_new_run(
    publication_db: psycopg.Connection, new_published: bool
) -> None:
    old_owner = owner_for(publication_db)
    # Simulate a missing reservation; admission must reconcile the old run
    # before reserving the same chain for its replacement.
    publication_db.execute("DELETE FROM public.chain_leases WHERE run_id=%s", (old_owner.run_id,))
    new_owner = owner_for(publication_db)
    if new_published:
        publish_collection(publication_db, new_owner, collection("newer"))
    before = snapshot(publication_db)
    with pytest.raises(OwnershipError, match="LEASE_LOST"):
        publish_collection(publication_db, old_owner, collection("stale-overwrite"))
    assert snapshot(publication_db) == before


def test_attempt_summary_and_logs_are_bounded_metadata_only(
    publication_db: psycopg.Connection,
) -> None:
    owner = owner_for(publication_db)
    result = collection("private-product-code")
    failed = BranchIdentity("victory", "002", "0")
    result = replace(
        result, attempted_branches=(failed, *result.attempted_branches), failed_attempt_count=1
    )
    stream = io.StringIO()
    publish_collection(
        publication_db, owner, result, logger=create_logger(transport=ConsoleTransport(stream))
    )
    assert publication_db.execute(
        "SELECT attempt_count,sampled_branch_ids FROM public.refresh_run_chains"
    ).fetchone() == (
        2,
        [
            {"subchain_id": "002", "store_id": "0", "successful": False},
            {"subchain_id": "001", "store_id": "0", "successful": True},
        ],
    )
    assert "private-product-code" not in stream.getvalue()
    assert SOURCE_TIME.isoformat() in stream.getvalue()
    assert "source_age_hours" in stream.getvalue()


def test_heartbeat_survives_a_publication_that_outlives_its_lock_timeout(
    publication_db: psycopg.Connection,
) -> None:
    """A long insert holds the lease row; the guard must retry, not lose ownership."""
    owner = owner_for(publication_db, ("victory",))
    publication_db.execute(
        "CREATE FUNCTION public.slow_publication() RETURNS trigger LANGUAGE plpgsql AS "
        "$$ BEGIN PERFORM pg_sleep(6.5); RETURN NEW; END $$"
    )
    publication_db.execute(
        "CREATE TRIGGER slow_publication BEFORE INSERT ON public.products "
        "FOR EACH ROW EXECUTE FUNCTION public.slow_publication()"
    )
    publication_db.execute("SET ROLE supermarket_ingestor")
    dsn = publication_db.info.dsn
    stream = io.StringIO()

    def publish() -> bool:
        with psycopg.connect(dsn, autocommit=True) as connection:
            connection.execute("SET ROLE supermarket_ingestor")
            return publish_collection(connection, owner, collection("new"))

    with psycopg.connect(dsn, autocommit=True) as renewal:
        renewal.execute("SET ROLE supermarket_ingestor")

        def renew() -> int:
            return heartbeat(renewal, owner, lease_seconds=300)

        with LeaseGuard(
            renew,
            logger=create_logger(transport=ConsoleTransport(stream)),
            interval_seconds=0.25,
            retry_seconds=0.1,
            lease_seconds=300,
        ) as guard:
            with ThreadPoolExecutor(max_workers=1) as workers:
                future = workers.submit(publish)
                # The first background pulse lands while the insert holds the rows.
                sleep(0.5)
                assert future.result(timeout=30) is True
            guard.check()
        assert not guard.wait_until_lost(0)
        # Stop the guard before using its renewal connection from this thread.
        assert heartbeat(renewal, owner, lease_seconds=300) == 0
    assert publication_db.execute("SELECT item_code FROM public.products").fetchall() == [("new",)]
    assert publication_db.execute("SELECT status FROM public.refresh_run_chains").fetchone() == (
        "SUCCEEDED",
    )
    assert "lease.heartbeat_contended" in stream.getvalue()
    assert "lease.heartbeat_failed" not in stream.getvalue()


def test_publication_reuses_unchanged_embeddings_and_retires_other_revisions(
    publication_db: psycopg.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    def forbid_remote_calls(*_args: object, **_kwargs: object) -> object:
        pytest.fail("Publication must not call a remote embedding service")

    monkeypatch.setattr(httpx.Client, "send", forbid_remote_calls)
    db = publication_db
    codes = ("changed", "blank", "price", "removed")
    assert publish_collection(db, owner_for(db), collection(*codes))

    def revisions() -> list[TupleRow]:
        return db.execute(
            "SELECT item_code, document_id, fingerprint, is_current, status, attempts "
            "FROM public.product_embedding_revisions ORDER BY document_id"
        ).fetchall()

    db.execute("UPDATE public.product_embedding_revisions SET status='ready', attempts=2")
    before = {row[0]: row for row in revisions()}
    assert set(before) == set(codes)
    assert len({row[1] for row in before.values()}) == len(codes)
    assert len({row[2] for row in before.values()}) == 1

    refreshed = collection("changed", "blank", "price")
    assert isinstance(refreshed.aggregation, XmlAggregation)
    updates = {
        "changed": {"item_name": "New name"},
        "blank": {"item_name": "  "},
        "price": {"item_price": "19.90"},
    }
    products = tuple(
        replace(product, fields=product.fields | updates[product.item_code])
        for product in refreshed.aggregation.products
    )
    refreshed = replace(refreshed, aggregation=replace(refreshed.aggregation, products=products))
    assert publish_collection(db, owner_for(db), refreshed)

    after = revisions()
    current = {row[0]: row for row in after if row[3]}
    assert set(current) == {"changed", "price"}
    assert current["price"] == before["price"]
    assert current["changed"][1] != before["changed"][1]
    assert current["changed"][4:] == ("pending", 0)
    assert {row[0] for row in after if not row[3]} == {"blank", "removed", "changed"}
    assert db.execute(
        "SELECT item_price FROM public.products WHERE item_code='price'"
    ).fetchone() == ("19.90",)


def test_publication_applies_the_active_contract_to_every_product(
    publication_db: psycopg.Connection,
) -> None:
    from ingestor.embeddings.text import CONTRACT
    from ingestor.repository.embeddings import enroll_matching_page

    db = publication_db
    initial = collection("milk", "bread")
    assert isinstance(initial.aggregation, XmlAggregation)
    bread, milk = (
        replace(product, fields=product.fields | {"item_name": product.item_code})
        for product in initial.aggregation.products
    )
    initial = replace(initial, aggregation=replace(initial.aggregation, products=(milk, bread)))
    assert publish_collection(db, owner_for(db), initial)
    custom = replace(CONTRACT, model="test/custom-embed", product_fields=("item_name",))
    _, (milk_id,) = enroll_matching_page(
        db, "victory", None, 10, name_terms=("milk",), contract=custom
    )
    db.execute("UPDATE public.product_embedding_revisions SET status='ready' WHERE is_current")
    assert publish_collection(db, owner_for(db), initial)
    # The stored per-row contract never pins a product to a stale contract:
    # republishing under the active contract re-enrolls milk under that contract.
    current = dict(
        db.execute(
            "SELECT item_code, document_id FROM public.product_embedding_revisions WHERE is_current"
        ).fetchall()
    )
    assert current["milk"] != milk_id
    assert current["bread"] is not None
    assert db.execute(
        "SELECT item_code, status, contract FROM public.product_embedding_revisions "
        "WHERE is_current ORDER BY item_code"
    ).fetchall() == [("bread", "ready", None), ("milk", "pending", None)]
    # The pre-enrollment revision and the retired custom-contract revision.
    assert db.execute(
        "SELECT count(*) FROM public.product_embedding_revisions "
        "WHERE item_code='milk' AND NOT is_current"
    ).fetchone() == (2,)

    edited_milk = replace(milk, fields=milk.fields | {"item_name": "Fresh milk"})
    refreshed = replace(
        initial, aggregation=replace(initial.aggregation, products=(edited_milk, bread))
    )
    assert publish_collection(db, owner_for(db), refreshed)
    assert db.execute(
        "SELECT item_code, status, contract FROM public.product_embedding_revisions "
        "WHERE is_current ORDER BY item_code"
    ).fetchall() == [("bread", "ready", None), ("milk", "pending", None)]


def test_republishing_under_one_contract_keeps_unchanged_revisions(
    publication_db: psycopg.Connection,
) -> None:
    db = publication_db
    owner = owner_for(db)
    assert publish_collection(db, owner, collection("same", "stable"))
    db.execute("UPDATE public.product_embedding_revisions SET status='ready', attempts=2")
    before = db.execute(
        "SELECT item_code, document_id, fingerprint, status, attempts "
        "FROM public.product_embedding_revisions ORDER BY document_id"
    ).fetchall()
    assert before
    assert publish_collection(db, owner_for(db), collection("same", "stable"))
    after = db.execute(
        "SELECT item_code, document_id, fingerprint, status, attempts "
        "FROM public.product_embedding_revisions ORDER BY document_id"
    ).fetchall()
    assert after == before


def test_republishing_with_changed_dimensions_replaces_revisions(
    publication_db: psycopg.Connection,
) -> None:
    from ingestor.embeddings.text import CONTRACT

    db = publication_db
    assert publish_collection(db, owner_for(db), collection("changed-a", "changed-b"))
    db.execute("UPDATE public.product_embedding_revisions SET status='ready', attempts=2")
    before = {
        code: document_id
        for code, document_id in db.execute(
            "SELECT item_code, document_id FROM public.product_embedding_revisions WHERE is_current"
        ).fetchall()
    }
    enlarged = replace(CONTRACT, dimensions=1024)
    assert publish_collection(
        db, owner_for(db), collection("changed-a", "changed-b"), contract=enlarged
    )
    current = db.execute(
        "SELECT item_code, document_id, status, attempts, contract "
        "FROM public.product_embedding_revisions WHERE is_current ORDER BY item_code"
    ).fetchall()
    assert [row[0] for row in current] == ["changed-a", "changed-b"]
    assert all(row[1] != before[row[0]] for row in current)
    assert all((row[2], row[3]) == ("pending", 0) for row in current)
    assert all(row[4]["dimensions"] == 1024 for row in current)
    assert db.execute(
        "SELECT count(*) FROM public.product_embedding_revisions WHERE NOT is_current"
    ).fetchone() == (2,)
    # Republishing under the resized contract keeps the same revisions.
    assert publish_collection(
        db, owner_for(db), collection("changed-a", "changed-b"), contract=enlarged
    )
    republished = db.execute(
        "SELECT document_id FROM public.product_embedding_revisions "
        "WHERE is_current ORDER BY document_id"
    ).fetchall()
    assert [row[0] for row in republished] == [row[1] for row in current]
