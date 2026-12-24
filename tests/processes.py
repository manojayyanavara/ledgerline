"""Run workers as separate processes, so tests can kill them."""

import os
import subprocess
import sys
from pathlib import Path

from fake_sarvam import API_KEY
from psycopg.conninfo import conninfo_to_dict

CRASH_WORKER = str(Path(__file__).parent / "crash_worker.py")
COMMAND = ["-c", "import ledgerline; ledgerline.main()", "worker"]


def start_worker(database, store, sarvam, cwd, args=COMMAND, api_key=API_KEY, **extra_env):
    pg = conninfo_to_dict(database)
    credentials = store._s3._request_signer._credentials
    env = {
        "PATH": os.environ["PATH"],
        "POSTGRES_HOST": pg["host"],
        "POSTGRES_PORT": str(pg["port"]),
        "POSTGRES_USER": pg["user"],
        "POSTGRES_DB": pg["dbname"],
        "POSTGRES_PASSWORD": pg["password"],
        "S3_ENDPOINT_URL": store._s3.meta.endpoint_url,
        "MINIO_ROOT_USER": credentials.access_key,
        "MINIO_ROOT_PASSWORD": credentials.secret_key,
        "SARVAM_API_KEY": api_key,
        "SARVAM_BASE_URL": sarvam.base_url,
    } | extra_env
    # Run away from the project folder, so the real .env is never read.
    return subprocess.Popen(
        [sys.executable, *args], cwd=cwd, env=env, stderr=subprocess.PIPE, text=True
    )
