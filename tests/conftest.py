import hashlib
import io
import os
import uuid
from collections.abc import Iterator

import psycopg
import pytest
from fake_sarvam import FakeSarvam
from psycopg import sql
from psycopg.conninfo import make_conninfo
from pypdf import PdfWriter
from testcontainers.community.minio import MinioContainer
from testcontainers.community.postgres import PostgresContainer

from ledgerline.migrate import migrate
from ledgerline.storage import ObjectStore

# Keep in step with compose.yaml.
POSTGRES_IMAGE = "postgres:16.16-alpine"
MINIO_IMAGE = "pgsty/minio:RELEASE.2026-08-04T00-00-00Z"


@pytest.fixture(scope="session")
def postgres() -> Iterator[str]:
    """A throwaway Postgres, separate from the one in compose.yaml."""
    with PostgresContainer(POSTGRES_IMAGE, driver=None) as container:
        yield container.get_connection_url()


@pytest.fixture(scope="session")
def migrated_template(postgres: str) -> str:
    with psycopg.connect(postgres, autocommit=True) as conn:
        conn.execute("CREATE DATABASE migrated")
    migrate(make_conninfo(postgres, dbname="migrated"))
    return "migrated"


def _new_database(postgres: str, template: str) -> str:
    name = f"test_{uuid.uuid4().hex}"
    with psycopg.connect(postgres, autocommit=True) as conn:
        conn.execute(
            sql.SQL("CREATE DATABASE {} TEMPLATE {}").format(
                sql.Identifier(name), sql.Identifier(template)
            )
        )
    return make_conninfo(postgres, dbname=name)


@pytest.fixture
def empty_database(postgres: str) -> str:
    return _new_database(postgres, "template0")


@pytest.fixture
def database(postgres: str, migrated_template: str) -> str:
    """Connection string for a fresh database with every migration applied."""
    return _new_database(postgres, migrated_template)


@pytest.fixture
def db(database: str) -> Iterator[psycopg.Connection]:
    with psycopg.connect(database, autocommit=True) as conn:
        yield conn


@pytest.fixture
def sarvam() -> Iterator[FakeSarvam]:
    with FakeSarvam() as server:
        yield server


@pytest.fixture(scope="session")
def store() -> Iterator[ObjectStore]:
    """A throwaway MinIO, separate from the one in compose.yaml."""
    with MinioContainer(MINIO_IMAGE) as container:
        config = container.get_config()
        store = ObjectStore(
            f"http://{config['endpoint']}",
            config["access_key"],
            config["secret_key"],
            bucket="ledgerline",
        )
        store.create_bucket()
        yield store


@pytest.fixture
def add_pdf(db, store):
    """Store a PDF whose page N is 100 + N points wide, so tests can tell pages apart."""

    def add(pages, content=None):
        if content is None:
            writer = PdfWriter()
            for page in range(1, pages + 1):
                writer.add_blank_page(width=100 + page, height=100)
            output = io.BytesIO()
            writer.write(output)
            content = output.getvalue()
        sha = hashlib.sha256(content + os.urandom(8)).hexdigest()
        uri = store.put(f"documents/{sha}.pdf", content, "application/pdf")
        return db.execute(
            "INSERT INTO document (sha256, file_uri, page_count) VALUES (%s, %s, %s) RETURNING id",
            (sha, uri, pages),
        ).fetchone()[0]

    return add
