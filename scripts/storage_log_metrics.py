#!/usr/bin/env python3
"""Count storage errors in a bounded journalctl window for node_exporter."""
import argparse
from collections import Counter
import sys

# The workers log failed steps but keep LastError in memory. Recovery can
# fail before /metrics starts. Keep label values independent of log contents.
EVENTS = {
    "history": ("HistoryColdWorker step failed",),
    "calltrace": ("CallTraceColdWorker step failed",),
    "journal_recovery": ("recover archive journal at head", "open archive journal "),
    "journal_write": ("archivejournal append ", "archivejournal sync ", "archivejournal publish ",
                      "encode archive journal block ", "archive journal encode block "),
}


def render(node, lines):
    counts = Counter()
    for line in lines:
        for name, patterns in EVENTS.items():
            if any(pattern in line for pattern in patterns):
                counts[name] += 1
    yield "# HELP gtron_storage_log_errors Storage failures in the last 15 minutes."
    yield "# TYPE gtron_storage_log_errors gauge"
    for name in EVENTS:
        yield f'gtron_storage_log_errors{{node="{node}",component="{name}"}} {counts[name]}'


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("node", choices=("gtron-mainnet", "gtron-nile"))
    for sample in render(parser.parse_args().node, sys.stdin):
        print(sample)
