"""Entry point: python solution/main.py <ingest|report|status> ... (see ledger/cli.py)."""
import sys

from ledger.cli import main

if __name__ == "__main__":
    sys.exit(main())
