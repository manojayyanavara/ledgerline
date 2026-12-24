from uuid import uuid4

import pytest
from botocore.exceptions import ClientError


def test_raw_output_comes_back_unchanged(store):
    content = '{"supplier": "सूर्यकिरण ट्रेडर्स"}'.encode()
    attempt = uuid4()
    uri = store.save_raw_output(attempt, content)
    assert uri == f"s3://ledgerline/raw/{attempt}.json"
    assert store.get(uri) == content


def test_saving_again_replaces_the_file(store):
    attempt = uuid4()
    first = store.save_raw_output(attempt, b"first")
    assert store.save_raw_output(attempt, b"second") == first
    assert store.get(first) == b"second"


def test_missing_file_is_an_error(store):
    with pytest.raises(ClientError, match="NoSuchKey"):
        store.get("s3://ledgerline/raw/missing.json")


def test_create_bucket_can_run_again(store):
    uri = store.save_raw_output(uuid4(), b"kept")
    store.create_bucket()
    assert store.get(uri) == b"kept"
