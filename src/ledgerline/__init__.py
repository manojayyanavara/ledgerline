import argparse

from ledgerline.config import Settings
from ledgerline.migrate import migrate


def main() -> None:
    parser = argparse.ArgumentParser(prog="ledgerline")
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("migrate", help="apply pending database migrations")
    parser.parse_args()

    applied = migrate(Settings().conninfo)
    print("\n".join(f"applied {name}" for name in applied) or "database is up to date")
