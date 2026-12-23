"""Insert rows that several test files need."""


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
