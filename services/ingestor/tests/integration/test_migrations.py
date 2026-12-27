import hashlib
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path

import psycopg
import pytest
from psycopg import sql

from ingestor.repository.migrate import (
    MigrationError,
    apply_migrations,
    load_migrations,
    main,
    migration_status,
    rollback_migration,
)
from tests.helpers import as_dict, as_list, json_dict, must, str_field

ROOT = Path(__file__).resolve().parents[4]


def test_status_does_not_bootstrap_or_mutate_an_empty_database(
    migration_db: psycopg.Connection,
) -> None:
    assert migration_status(migration_db, load_migrations(ROOT)) == ()
    assert must(migration_db.execute("SELECT to_regnamespace('supermarket')").fetchone())[0] is None


def test_apply_is_idempotent_and_records_forward_and_rollback_checksums(
    migration_db: psycopg.Connection,
) -> None:
    migrations = load_migrations(ROOT)
    assert apply_migrations(migration_db, migrations) == (
        "001",
        "002",
        "003",
        "004",
        "005",
        "006",
        "007",
        "008",
        "009",
        "010",
        "011",
        "012",
        "013",
        "014",
        "015",
    )
    assert apply_migrations(migration_db, migrations) == ()
    assert migration_status(migration_db, migrations) == (
        "001",
        "002",
        "003",
        "004",
        "005",
        "006",
        "007",
        "008",
        "009",
        "010",
        "011",
        "012",
        "013",
        "014",
        "015",
    )
    record = migration_db.execute(
        "SELECT checksum,rollback_checksum FROM public.schema_migrations WHERE version='001'"
    ).fetchone()
    assert record == (migrations[0].checksum, migrations[0].rollback_checksum)


def test_015_resets_embedding_tracking_without_touching_the_catalog(
    migration_db: psycopg.Connection,
) -> None:
    from ingestor.repository.admission import admit_run
    from ingestor.repository.embeddings import backfill_page

    db = migration_db
    migrations = load_migrations(ROOT)
    apply_migrations(db, migrations[:14])
    run = admit_run(db, ("victory",))
    db.execute(
        "INSERT INTO public.products "
        "(chain_id,item_code,item_name,item_price,quantity,unit_qty,sample_count,run_id,"
        "country_code) VALUES ('victory','01','Milk','10.50','1','L',1,%s,'IL'),"
        "('victory','02','Bread','7.25','1','L',1,%s,'IL')",
        (run.id, run.id),
    )
    db.execute(
        "INSERT INTO public.product_embedding_revisions "
        "(chain_id,item_code,passage,fingerprint,is_current,status) VALUES "
        "('victory','01','Milk',repeat('0',64),true,'ready'),"
        "('victory','01','Old milk',repeat('1',64),false,'ready'),"
        "('victory','02','Bread',repeat('2',64),true,'pending')"
    )
    db.execute(
        "UPDATE public.product_embedding_backfill SET chain_id='victory', item_code='02', "
        "complete=true, scope_key=repeat('a',64)"
    )
    catalog_before = db.execute(
        "SELECT * FROM public.products ORDER BY chain_id,item_code"
    ).fetchall()

    assert apply_migrations(db, migrations) == ("015",)
    assert db.execute("SELECT count(*) FROM public.product_embedding_revisions").fetchone() == (0,)
    assert db.execute(
        "SELECT chain_id,item_code,complete,scope_key FROM public.product_embedding_backfill"
    ).fetchone() == (None, None, False, None)
    assert (
        db.execute("SELECT * FROM public.products ORDER BY chain_id,item_code").fetchall()
        == catalog_before
    )

    with psycopg.connect(db.info.dsn, autocommit=True) as worker:
        worker.execute("SET ROLE supermarket_ingestor")
        page = backfill_page(worker, 64)
    assert page.registered == 2
    assert db.execute(
        "SELECT count(*) FROM public.product_embedding_revisions WHERE is_current"
    ).fetchone() == (2,)

    assert apply_migrations(db, migrations) == ()
    assert migration_status(db, migrations)[-1] == "015"


def test_changed_applied_sql_is_rejected_before_further_work(
    migration_db: psycopg.Connection,
) -> None:
    migrations = load_migrations(ROOT)
    apply_migrations(migration_db, migrations)
    drifted = (replace(migrations[0], checksum="f" * 64), *migrations[1:])
    with pytest.raises(MigrationError, match="MIGRATION_DRIFT"):
        apply_migrations(migration_db, drifted)
    assert must(migration_db.execute("SELECT count(*) FROM public.chains").fetchone())[0] == 10


def test_explicit_rollback_removes_domain_tables_and_can_be_reapplied(
    migration_db: psycopg.Connection,
) -> None:
    migrations = load_migrations(ROOT)
    apply_migrations(migration_db, migrations)
    rollback_migration(migration_db, migrations, version="015")
    rollback_migration(migration_db, migrations, version="014")
    rollback_migration(migration_db, migrations, version="013")
    rollback_migration(migration_db, migrations, version="012")
    rollback_migration(migration_db, migrations, version="011")
    rollback_migration(migration_db, migrations, version="010")
    rollback_migration(migration_db, migrations, version="009")
    rollback_migration(migration_db, migrations, version="008")
    rollback_migration(migration_db, migrations, version="007")
    rollback_migration(migration_db, migrations, version="006")
    rollback_migration(migration_db, migrations, version="005")
    rollback_migration(migration_db, migrations, version="004")
    rollback_migration(migration_db, migrations, version="003")
    rollback_migration(migration_db, migrations, version="002")
    rollback_migration(migration_db, migrations, version="001")
    assert migration_status(migration_db, migrations) == ()
    assert (
        must(migration_db.execute("SELECT to_regclass('supermarket.products')").fetchone())[0]
        is None
    )
    assert migration_db.execute(
        "SELECT rolcanlogin FROM pg_roles WHERE rolname='supermarket_ingestor'"
    ).fetchone() == (False,)
    assert apply_migrations(migration_db, migrations) == (
        "001",
        "002",
        "003",
        "004",
        "005",
        "006",
        "007",
        "008",
        "009",
        "010",
        "011",
        "012",
        "013",
        "014",
        "015",
    )


def test_failed_sql_rolls_back_ddl_and_ledger_for_the_entire_batch(
    migration_db: psycopg.Connection,
) -> None:
    migrations = load_migrations(ROOT)
    invalid_sql = "CREATE TABLE public.marker(id integer); SELECT definitely_missing_column;"
    broken = replace(
        migrations[0],
        version="016",
        name="016_broken.sql",
        forward=invalid_sql,
        checksum=hashlib.sha256(invalid_sql.encode()).hexdigest(),
    )
    with pytest.raises(psycopg.errors.UndefinedColumn):
        apply_migrations(migration_db, migrations + (broken,))
    assert must(migration_db.execute("SELECT to_regnamespace('supermarket')").fetchone())[0] is None


def test_concurrent_runners_apply_each_version_once(migration_db: psycopg.Connection) -> None:
    migrations = load_migrations(ROOT)

    def apply_once(_index: int) -> tuple[str, ...]:
        with psycopg.connect(migration_db.info.dsn, autocommit=True) as connection:
            return apply_migrations(connection, migrations)

    with ThreadPoolExecutor(max_workers=2) as workers:
        results = list(workers.map(apply_once, range(2)))
    assert sorted(results) == [
        (),
        tuple(migration.version for migration in migrations),
    ]
    assert migration_status(migration_db, migrations) == (
        "001",
        "002",
        "003",
        "004",
        "005",
        "006",
        "007",
        "008",
        "009",
        "010",
        "011",
        "012",
        "013",
        "014",
        "015",
    )


def test_rollback_only_targets_the_latest_applied_version(migration_db: psycopg.Connection) -> None:
    migrations = load_migrations(ROOT)
    apply_migrations(migration_db, migrations)
    with pytest.raises(MigrationError, match="ROLLBACK_MUST_TARGET_LATEST"):
        rollback_migration(migration_db, migrations, version="000")
    assert migration_status(migration_db, migrations) == (
        "001",
        "002",
        "003",
        "004",
        "005",
        "006",
        "007",
        "008",
        "009",
        "010",
        "011",
        "012",
        "013",
        "014",
        "015",
    )


def test_cli_status_apply_and_rollback_use_only_explicit_admin_environment(
    migration_db: psycopg.Connection,
) -> None:
    url = (
        f"postgresql://{migration_db.info.user}@127.0.0.1:"
        f"{migration_db.info.port}/{migration_db.info.dbname}"
    )
    env = {"DATABASE_URL": url}
    assert main(["status"], env=env) == 0
    assert main(["apply"], env=env) == 0
    assert main(["rollback", "--version", "015"], env=env) == 0
    assert main(["rollback", "--version", "014"], env=env) == 0
    assert main(["rollback", "--version", "013"], env=env) == 0
    assert main(["rollback", "--version", "012"], env=env) == 0
    assert main(["rollback", "--version", "011"], env=env) == 0
    assert main(["rollback", "--version", "010"], env=env) == 0
    assert main(["rollback", "--version", "009"], env=env) == 0
    assert main(["rollback", "--version", "008"], env=env) == 0
    assert main(["rollback", "--version", "007"], env=env) == 0
    assert main(["rollback", "--version", "006"], env=env) == 0
    assert main(["rollback", "--version", "005"], env=env) == 0
    assert main(["rollback", "--version", "004"], env=env) == 0
    assert main(["rollback", "--version", "003"], env=env) == 0
    assert main(["rollback", "--version", "002"], env=env) == 0
    assert main(["rollback", "--version", "001"], env=env) == 0
    assert migration_status(migration_db, load_migrations(ROOT)) == ()


def test_runtime_roles_cannot_modify_or_inspect_migration_history(
    migration_db: psycopg.Connection,
) -> None:
    apply_migrations(migration_db, load_migrations(ROOT))
    for role in ("supermarket_search", "supermarket_control", "supermarket_ingestor"):
        with migration_db.transaction():
            migration_db.execute(sql.SQL("SET LOCAL ROLE {}").format(sql.Identifier(role)))
            with pytest.raises(psycopg.errors.InsufficientPrivilege):
                with migration_db.transaction():
                    migration_db.execute(
                        "SELECT * FROM public.schema_migrations WHERE version='001'"
                    )


def test_upgrade_moves_existing_data_and_removes_legacy_schema(
    migration_db: psycopg.Connection,
) -> None:
    migrations = load_migrations(ROOT)
    apply_migrations(migration_db, migrations[:1])
    migration_db.execute(
        "UPDATE supermarket.chains SET display_name='Preserved' WHERE id='rami-levy'"
    )
    assert apply_migrations(migration_db, migrations) == (
        "002",
        "003",
        "004",
        "005",
        "006",
        "007",
        "008",
        "009",
        "010",
        "011",
        "012",
        "013",
        "014",
        "015",
    )
    assert must(migration_db.execute("SELECT to_regnamespace('supermarket')").fetchone())[0] is None
    assert (
        must(
            migration_db.execute(
                "SELECT display_name FROM public.chains WHERE id='rami-levy'"
            ).fetchone()
        )[0]
        == "Preserved"
    )
    assert migration_status(migration_db, migrations) == (
        "001",
        "002",
        "003",
        "004",
        "005",
        "006",
        "007",
        "008",
        "009",
        "010",
        "011",
        "012",
        "013",
        "014",
        "015",
    )


def test_xml_migration_preserves_known_existing_values_and_removes_old_columns(
    migration_db: psycopg.Connection,
) -> None:
    from ingestor.repository.admission import admit_run

    migrations = load_migrations(ROOT)
    apply_migrations(migration_db, migrations[:2])
    run = admit_run(migration_db, ("victory",))
    migration_db.execute(
        "INSERT INTO public.products(chain_id,item_code,name,price,is_weighted,sample_count,"
        "source_updated_at,newest_source_updated_at,run_id,normalized_name,name_tokens,"
        "source_quantity,source_unit_qty,package_quantity,package_unit,item_price_updated_at) "
        "VALUES ('victory','001','Existing',12.90,false,1,now(),now(),%s,'existing',"
        "ARRAY['existing'],60,'גרם',60,'g','2024-03-14 14:38:43+00')",
        (run.id,),
    )
    assert apply_migrations(migration_db, migrations) == (
        "003",
        "004",
        "005",
        "006",
        "007",
        "008",
        "009",
        "010",
        "011",
        "012",
        "013",
        "014",
        "015",
    )
    assert migration_db.execute(
        "SELECT item_code,item_name,item_price,quantity,unit_qty,price_update_time "
        "FROM public.products"
    ).fetchone() == ("001", "Existing", "12.9000", "60", "גרם", "2024-03-14 14:38:43+00")
    columns = {
        r[0]
        for r in migration_db.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema='public' AND table_name='products'"
        ).fetchall()
    }
    assert not columns.intersection(
        {"compatibility_metadata", "source_updated_at", "newest_source_updated_at", "name", "price"}
    )
    rollback_migration(migration_db, migrations, version="015")
    rollback_migration(migration_db, migrations, version="014")
    rollback_migration(migration_db, migrations, version="013")
    rollback_migration(migration_db, migrations, version="012")
    rollback_migration(migration_db, migrations, version="011")
    rollback_migration(migration_db, migrations, version="010")
    rollback_migration(migration_db, migrations, version="009")
    rollback_migration(migration_db, migrations, version="008")
    rollback_migration(migration_db, migrations, version="007")
    rollback_migration(migration_db, migrations, version="006")
    rollback_migration(migration_db, migrations, version="005")
    rollback_migration(migration_db, migrations, version="004")
    rollback_migration(migration_db, migrations, version="003")
    assert migration_db.execute(
        "SELECT item_code,name,price::text FROM public.products"
    ).fetchone() == (
        "001",
        "Existing",
        "12.9000",
    )


def test_legacy_rollback_refuses_unrepresentable_raw_values_without_losing_rows(
    migration_db: psycopg.Connection,
) -> None:
    from ingestor.repository.admission import admit_run

    migrations = load_migrations(ROOT)
    apply_migrations(migration_db, migrations)
    run = admit_run(migration_db, ("victory",))
    migration_db.execute(
        "INSERT INTO public.products "
        "(chain_id,item_code,item_price,sample_count,run_id,country_code) "
        "VALUES ('victory','001','not numeric',1,%s,'IL')",
        (run.id,),
    )
    rollback_migration(migration_db, migrations, version="015")
    rollback_migration(migration_db, migrations, version="014")
    rollback_migration(migration_db, migrations, version="013")
    rollback_migration(migration_db, migrations, version="012")
    rollback_migration(migration_db, migrations, version="011")
    rollback_migration(migration_db, migrations, version="010")
    rollback_migration(migration_db, migrations, version="009")
    rollback_migration(migration_db, migrations, version="008")
    rollback_migration(migration_db, migrations, version="007")
    rollback_migration(migration_db, migrations, version="006")
    rollback_migration(migration_db, migrations, version="005")
    rollback_migration(migration_db, migrations, version="004")
    with pytest.raises(psycopg.Error):
        rollback_migration(migration_db, migrations, version="003")
    assert migration_db.execute("SELECT item_price FROM public.products").fetchone() == (
        "not numeric",
    )
    assert migration_status(migration_db, migrations) == ("001", "002", "003")


def test_search_token_backfill_preserves_names_and_matches_existing_token_rules(
    migration_db: psycopg.Connection,
) -> None:
    from ingestor.repository.admission import admit_run

    migrations = load_migrations(ROOT)
    apply_migrations(migration_db, migrations[:3])
    run = admit_run(migration_db, ("victory",))
    raw_fixture = json_dict(
        (ROOT / "contracts/fixtures/normalization.json").read_text(encoding="utf-8")
    )
    cases = [as_dict(entry) for entry in as_list(raw_fixture["cases"])]
    with migration_db.cursor() as cursor:
        cursor.executemany(
            "INSERT INTO public.products(chain_id,item_code,item_name,sample_count,run_id) "
            "VALUES ('victory',%s,%s,1,%s)",
            [(str(i), str_field(case, "input"), run.id) for i, case in enumerate(cases)],
        )
    assert apply_migrations(migration_db, migrations) == (
        "004",
        "005",
        "006",
        "007",
        "008",
        "009",
        "010",
        "011",
        "012",
        "013",
        "014",
        "015",
    )
    assert must(migration_db.execute("SELECT count(*) FROM public.products").fetchone())[0] == len(
        cases
    )
    for i, case in enumerate(cases):
        assert migration_db.execute(
            "SELECT item_name,name_tokens FROM public.products WHERE item_code=%s", (str(i),)
        ).fetchone() == (str_field(case, "input"), as_list(case["tokens"]))
    columns = {
        r[0]
        for r in migration_db.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema='public' AND table_name='products'"
        ).fetchall()
    }
    assert {"item_nm", "xml_fields", "normalized_name"}.isdisjoint(columns)
    assert "name_tokens" in columns


def test_duplicate_field_migration_merges_values_without_overwriting_canonical_data(
    migration_db: psycopg.Connection,
) -> None:
    from ingestor.repository.admission import admit_run

    migrations = load_migrations(ROOT)
    apply_migrations(migration_db, migrations[:4])
    run = admit_run(migration_db, ("victory",))
    migration_db.execute(
        "INSERT INTO public.products(chain_id,item_code,item_name,name_tokens,sample_count,run_id,"
        "manufacturer_name,bls_weighted,price_update_date) "
        "VALUES ('victory','001','Original',ARRAY['original'],1,%s,'Maker','0','unchanged time')",
        (run.id,),
    )
    migration_db.execute(
        "INSERT INTO public.products(chain_id,item_code,sample_count,run_id,manufacture_name,"
        "manufacturer_name,b_is_weighted,bls_weighted,price_update_time,price_update_date) "
        "VALUES ('victory','002',1,%s,'','Other','0','1','canonical','alternate')",
        (run.id,),
    )
    assert apply_migrations(migration_db, migrations) == (
        "005",
        "006",
        "007",
        "008",
        "009",
        "010",
        "011",
        "012",
        "013",
        "014",
        "015",
    )
    assert migration_db.execute(
        "SELECT manufacture_name,b_is_weighted,price_update_time,item_name,name_tokens "
        "FROM public.products WHERE item_code='001'"
    ).fetchone() == ("Maker", "0", "unchanged time", "Original", ["original"])
    assert migration_db.execute(
        "SELECT manufacture_name,b_is_weighted,price_update_time "
        "FROM public.products WHERE item_code='002'"
    ).fetchone() == ("", "0", "canonical")
    columns = {
        r[0]
        for r in migration_db.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema='public' AND table_name='products'"
        ).fetchall()
    }
    assert {"manufacturer_name", "bls_weighted", "price_update_date"}.isdisjoint(columns)
