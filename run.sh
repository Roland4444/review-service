#!/bin/bash
set -euo pipefail
umask 077
cd -- "$(dirname -- "$0")"
if [[ ! -f .env ]]; then
    echo 'Create .env from deploy/review-service.env.example first' >&2
    exit 1
fi
set -a
source ./.env
set +a
exec ./target/release/sbis-review-service
