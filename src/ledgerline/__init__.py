import argparse
import logging
import signal
import sys
import threading

import psycopg
import uvicorn

from ledgerline.api import create_app
from ledgerline.config import ApiSettings, Settings, StorageSettings, WorkerSettings
from ledgerline.migrate import migrate
from ledgerline.sarvam import AccountBlocked, SarvamClient
from ledgerline.storage import ObjectStore
from ledgerline.worker import Worker, WorkerConfig


def main() -> None:
    parser = argparse.ArgumentParser(prog="ledgerline")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("migrate", help="apply pending database migrations")
    commands.add_parser("worker", help="process queued tasks; this spends Sarvam credits")
    commands.add_parser("api", help="serve the upload API on this machine")
    args = parser.parse_args()

    if args.command == "migrate":
        applied = migrate(Settings().conninfo)
        if applied:
            print("\n".join(f"applied {name}" for name in applied))
        else:
            print("database is up to date")
    elif args.command == "api":
        run_api(ApiSettings())
    else:
        run_workers(WorkerSettings())


def object_store(settings: StorageSettings) -> ObjectStore:
    return ObjectStore(
        settings.s3_endpoint_url,
        settings.minio_root_user,
        settings.minio_root_password.get_secret_value(),
        settings.s3_bucket,
    )


def run_api(settings: ApiSettings) -> None:
    app = create_app(
        settings.conninfo,
        object_store(settings),
        chunk_pages=settings.chunk_pages,
        max_upload_mb=settings.max_upload_mb,
    )
    uvicorn.run(app, host="127.0.0.1", port=settings.api_port)  # no login, so local only


def run_workers(settings: WorkerSettings) -> None:
    """Run worker threads until Ctrl-C, SIGTERM, or an error in any of them."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)

    stop = threading.Event()
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: stop.set())

    store = object_store(settings)
    store.create_bucket()
    config = WorkerConfig(budget_cap=settings.budget_cap_credits, language=settings.sarvam_language)
    errors: list[Exception] = []

    def work(client: SarvamClient) -> None:
        try:
            with psycopg.connect(settings.conninfo, autocommit=True) as conn:
                Worker(conn, client, store, config, stop).run()
        except AccountBlocked as error:
            logging.error("Sarvam refused the account, so all workers are stopping: %s", error)
            errors.append(error)
        except Exception as error:
            logging.exception("worker crashed, so all workers are stopping")
            errors.append(error)
        finally:
            stop.set()

    api_key = settings.sarvam_api_key.get_secret_value()
    with SarvamClient(api_key, settings.sarvam_base_url) as client:
        threads = [
            threading.Thread(target=work, args=(client,)) for _ in range(settings.worker_threads)
        ]
        logging.info("starting %d workers, budget cap %s", len(threads), config.budget_cap)
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
    if errors:
        sys.exit(1)
