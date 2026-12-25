"""The JSON API. Routes only translate HTTP; the rules are in the service modules.

It has no login, so only run it on your own machine.
"""

from collections.abc import Iterator
from contextlib import asynccontextmanager
from typing import Annotated
from uuid import UUID

import psycopg
from fastapi import Depends, FastAPI, Form, HTTPException, Query, Response, UploadFile
from pydantic import BaseModel

from ledgerline import documents, review
from ledgerline.storage import ObjectStore


class Approval(BaseModel):
    reviewer: str
    corrections: dict[str, object] = {}
    operation: str = "extract_basic"
    schema_version: str = "v1"
    accept_anyway: bool = False


class Rejection(BaseModel):
    reviewer: str
    reason: str


def create_app(
    conninfo: str, store: ObjectStore, *, chunk_pages: int = 20, max_upload_mb: int = 50
) -> FastAPI:
    @asynccontextmanager
    async def lifespan(_: FastAPI):
        store.create_bucket()
        yield

    app = FastAPI(title="ledgerline", lifespan=lifespan)

    def connection() -> Iterator[psycopg.Connection]:
        with psycopg.connect(conninfo, autocommit=True) as conn:
            yield conn

    Database = Annotated[psycopg.Connection, Depends(connection)]

    @app.post("/documents", status_code=201)
    def upload(
        file: UploadFile,
        conn: Database,
        response: Response,
        operation: Annotated[str, Form()] = "extract_basic",
        schema_version: Annotated[str, Form()] = "v1",
    ) -> documents.Ingested:
        limit = max_upload_mb * 1024 * 1024
        content = file.file.read(limit + 1)
        if len(content) > limit:
            raise HTTPException(413, f"the file is larger than {max_upload_mb} MB")
        try:
            result = documents.ingest(
                conn,
                store,
                content,
                operation=operation,
                schema_version=schema_version,
                chunk_pages=chunk_pages,
            )
        except documents.InvalidUpload as error:
            raise HTTPException(422, str(error)) from error
        if not result.created:
            response.status_code = 200
        return result

    @app.get("/documents/{document_id}")
    def show(document_id: UUID, conn: Database) -> documents.DocumentSummary:
        if document := documents.get(conn, document_id):
            return document
        raise HTTPException(404, "no such document")

    @app.get("/documents/{document_id}/file")
    def original(document_id: UUID, conn: Database) -> Response:
        content = documents.file_of(conn, store, document_id)
        if content is None:
            raise HTTPException(404, "no such document")
        return Response(content, media_type="application/pdf")

    @app.get("/reviews")
    def reviews(
        conn: Database, limit: Annotated[int, Query(ge=1, le=200)] = 50
    ) -> list[review.Pending]:
        return review.queue(conn, limit)

    @app.post("/documents/{document_id}/approve")
    def approve(document_id: UUID, approval: Approval, conn: Database) -> documents.DocumentSummary:
        if documents.get(conn, document_id) is None:
            raise HTTPException(404, "no such document")
        try:
            review.approve(conn, document_id, **approval.model_dump())
        except review.NothingToReview as error:
            raise HTTPException(409, str(error)) from error
        except review.InvalidCorrection as error:
            raise HTTPException(422, str(error)) from error
        return documents.get(conn, document_id)

    @app.post("/documents/{document_id}/reject")
    def reject(
        document_id: UUID, rejection: Rejection, conn: Database
    ) -> documents.DocumentSummary:
        if documents.get(conn, document_id) is None:
            raise HTTPException(404, "no such document")
        try:
            review.reject(conn, document_id, **rejection.model_dump())
        except review.NothingToReview as error:
            raise HTTPException(409, str(error)) from error
        except review.InvalidCorrection as error:
            raise HTTPException(422, str(error)) from error
        return documents.get(conn, document_id)

    return app
