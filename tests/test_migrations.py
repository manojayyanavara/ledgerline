import pytest
from psycopg import errors

from ledgerline.migrate import MigrationError, migrate


def add_document(db, sha="a" * 64):
    return db.execute(
        "INSERT INTO document (sha256, file_uri) VALUES (%s, 's3://documents/a.pdf') RETURNING id",
        (sha,),
    ).fetchone()[0]


def add_task(db, document_id, page_from=1, page_to=20, schema_version="v1", parent=None):
    return db.execute(
        """
        INSERT INTO chunk_task (document_id, parent_task_id, provider, operation,
                                schema_version, page_from, page_to)
        VALUES (%s, %s, 'sarvam', 'extract_basic', %s, %s, %s) RETURNING id
        """,
        (document_id, parent, schema_version, page_from, page_to),
    ).fetchone()[0]


def add_attempt(db, task_id, key="key-1"):
    return db.execute(
        """
        INSERT INTO provider_attempt (chunk_task_id, provider, idempotency_key, request_hash,
                                      reserved_credits)
        VALUES (%s, 'sarvam', %s, 'hash', 20) RETURNING id
        """,
        (task_id, key),
    ).fetchone()[0]


def test_migrate_applies_once(empty_database):
    assert migrate(empty_database) == ["001_initial.sql"]
    assert migrate(empty_database) == []


def test_editing_an_applied_migration_is_refused(empty_database, tmp_path):
    file = tmp_path / "001_a.sql"
    file.write_text("CREATE TABLE a (id int)")
    migrate(empty_database, tmp_path)
    file.write_text("CREATE TABLE a (id bigint)")
    with pytest.raises(MigrationError, match="changed after it was applied"):
        migrate(empty_database, tmp_path)


def test_failed_migration_leaves_nothing_behind(empty_database, tmp_path):
    (tmp_path / "001_a.sql").write_text("CREATE TABLE a (id int)")
    (tmp_path / "002_b.sql").write_text("CREATE TABLE b (id int); SELECT * FROM missing")
    with pytest.raises(errors.UndefinedTable):
        migrate(empty_database, tmp_path)
    (tmp_path / "002_b.sql").write_text("CREATE TABLE b (id int)")
    assert migrate(empty_database, tmp_path) == ["001_a.sql", "002_b.sql"]


def test_same_file_is_one_document(db):
    add_document(db)
    with pytest.raises(errors.UniqueViolation):
        add_document(db)


def test_a_page_cannot_be_planned_twice(db):
    document = add_document(db)
    add_task(db, document, 1, 20)
    add_task(db, document, 21, 40)
    with pytest.raises(errors.ExclusionViolation):
        add_task(db, document, 1, 10)  # what a smaller chunk size would produce


def test_new_schema_version_can_reprocess_pages(db):
    document = add_document(db)
    add_task(db, document, schema_version="v1")
    add_task(db, document, schema_version="v2")


def test_failed_pages_can_be_resent_as_a_child_task(db):
    document = add_document(db)
    parent = add_task(db, document, 1, 20)
    add_task(db, document, 7, 7, parent=parent)


def test_active_task_must_have_a_lease(db):
    task = add_task(db, add_document(db))
    with pytest.raises(errors.CheckViolation):
        db.execute("UPDATE chunk_task SET status = 'CLAIMED' WHERE id = %s", (task,))


def test_task_cannot_have_two_open_attempts(db):
    task = add_task(db, add_document(db))
    attempt = add_attempt(db, task, "key-1")
    with pytest.raises(errors.UniqueViolation):
        add_attempt(db, task, "key-2")

    db.execute(
        """
        UPDATE provider_attempt SET state = 'FAILED', pages_billed = 0, cost_credits = 0,
                                    finished_at = now()
        WHERE id = %s
        """,
        (attempt,),
    )
    add_attempt(db, task, "key-2")


def test_attempt_cannot_complete_without_its_raw_output(db):
    attempt = add_attempt(db, add_task(db, add_document(db)))
    with pytest.raises(errors.CheckViolation):
        db.execute(
            """
            UPDATE provider_attempt SET state = 'COMPLETED', provider_job_id = 'job-1',
                                        pages_billed = 20, cost_credits = 20, finished_at = now()
            WHERE id = %s
            """,
            (attempt,),
        )
