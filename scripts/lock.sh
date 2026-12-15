#!/usr/bin/env bash
# Regenerate every requirements.txt lock from its requirements.in.
#
# - Every package, including transitive ones, is pinned with hashes, so
#   pip installs exactly what was reviewed (--require-hashes is implied).
# - The root lock (dev/CI) is resolved first; each service lock is then
#   constrained to it, so the tests run the same versions the images ship.
# - uv keeps existing pins unless a requirements.in changes; pass
#   --upgrade (or --upgrade-package NAME) to move versions deliberately.
#
# Requires uv (https://docs.astral.sh/uv/): pip install uv
set -euo pipefail
cd "$(dirname "$0")/.."

common=(--python-version 3.11 --python-platform linux --generate-hashes
        --custom-compile-command "scripts/lock.sh" --quiet)

uv pip compile requirements.in -o requirements.txt "${common[@]}" "$@"
for svc in streamer daemon app api; do
  uv pip compile "$svc/requirements.in" -o "$svc/requirements.txt" \
    --constraint requirements.txt "${common[@]}" "$@"
done
