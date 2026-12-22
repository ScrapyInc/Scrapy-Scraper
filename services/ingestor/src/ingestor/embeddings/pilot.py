"""Run a one-time, measured embedding pilot from the hosted workflow."""

from time import monotonic

import httpx

from ..config import load_embedding_service_settings, load_settings
from ..environment import load_environment
from ..logging import create_logger
from ..repository.connection import make_connection_factory
from ..repository.embeddings import enroll_pilot
from .client import GeminiEmbedder
from .remote import RemoteError
from .vector_store import ZillizVectorStore
from .worker import drain


def main() -> int:
    logger = create_logger(environment="embedding-pilot")
    try:
        env = load_environment()
        settings = load_settings(env, require_database=True)
        services = load_embedding_service_settings(env)
        connect = make_connection_factory(env["DATABASE_URL"], env=env)
        batch_size = settings.embedding_batch_size
        contract = settings.embedding.contract
        with connect() as connection, httpx.Client(timeout=10, trust_env=False) as http:
            store = ZillizVectorStore(
                http,
                services.zilliz_uri,
                services.zilliz_token,
                services.zilliz_collection,
                dimensions=contract.dimensions,
            )
            store.validate_schema()
            rows_before = store.row_count()
            documents, pair = enroll_pilot(connection)
            logger.info(
                "embeddings.pilot_started",
                "Pilot cohort registered",
                selected_count=len(documents),
                ready_before=0,
                zilliz_rows_before=rows_before,
            )
            started = monotonic()
            result = drain(
                connection,
                GeminiEmbedder(
                    http, services.embedding_api_key, services.embedding_base_url, batch_size
                ),
                store,
                batch_size=batch_size,
                limit=len(documents),
                time_budget=300,
                document_ids=documents,
            )
            elapsed = monotonic() - started
            ready = {
                doc_id
                for (doc_id,) in connection.execute(
                    "SELECT document_id FROM public.ready_product_embeddings "
                    "WHERE document_id = ANY(%s)",
                    (list(documents),),
                )
            }
            superseded = connection.execute(
                "SELECT count(*) FROM public.product_embedding_revisions "
                "WHERE document_id = ANY(%s) AND NOT is_current",
                (list(documents),),
            ).fetchone()[0]
            logger.info(
                "embeddings.pilot_drain_finished",
                "Pilot cohort drained",
                ready_count=len(ready),
                retry_count=result.retry,
                failed_count=result.failed,
                superseded_count=superseded,
                elapsed_seconds=round(elapsed, 2),
                ready_per_minute=round(60 * len(ready) / elapsed, 2),
                vector_bytes=4 * contract.dimensions * len(ready),
                error_code=result.stopped_for,
            )
            pair_verified = ready.issuperset(pair) and store.verify_documents(pair)
            logger.info(
                "embeddings.pilot_verified",
                "Pilot vector verification completed",
                zilliz_rows_after=store.row_count(),
                duplicate_pair_verified=pair_verified,
            )
            return int(len(ready) != len(documents) or not pair_verified)
    except RemoteError as error:
        logger.error("embeddings.pilot_failed", "Pilot stopped", error_code=str(error))
        return 1
    except Exception as error:
        logger.error("embeddings.pilot_failed", "Pilot stopped", error=error)
        return 1
    finally:
        logger.flush()


if __name__ == "__main__":
    raise SystemExit(main())
