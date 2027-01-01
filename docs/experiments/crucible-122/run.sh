#!/bin/sh
# Run the given phases, at most 4 cells at once. Finished cells are skipped.
cd "$(dirname "$0")" && ./cells.py "$@" | xargs -d '\n' -P 4 -I{} sh -c '{}'
