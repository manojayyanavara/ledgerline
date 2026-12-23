import uuid
from collections.abc import Iterator

import psycopg
import pytest
from fake_sarvam import FakeSarvam
from psycopg import sql
from psycopg.conninfo import make_conninfo
from testcontainers.community.postgres import PostgresContainer

from ledgerline.migrate import migrate

POSTGRES_IMAGE = "postgres:16.16-alpine"  # keep in step with compose.yaml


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
