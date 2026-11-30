#!/bin/sh
set -eu
cd "$(dirname "$0")"
exec docker compose run --rm --build --no-deps verify python -B -m unittest discover -s tests -v
