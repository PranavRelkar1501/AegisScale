#!/usr/bin/env bash
# Delete the local AegisScale kind cluster (and everything in it).
set -euo pipefail
kind delete cluster --name aegisscale
