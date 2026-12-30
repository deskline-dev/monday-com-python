"""Quickstart: list accounts from a connected Monday.com account.

Run with DESKLINE_API_KEY set and an end user ID:
    python examples/quickstart.py cons_...
"""

import sys

from deskline_monday_com import DesklineMondayComClient


def main() -> None:
    client = DesklineMondayComClient()
    api = client.for_consumer(sys.argv[1])
    for record in api.iterate_accounts(limit=50):
        print(record["id"])


if __name__ == "__main__":
    main()
