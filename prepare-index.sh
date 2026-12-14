#!/bin/bash
set -euo pipefail
cd -- "$(dirname -- "$0")"
# The exact adapted ID-Control HTML and JS are now included in the patch.
test -s assets/index.html
test -s assets/review-index.js
printf 'INDEX OK: %s/assets/index.html\n' "$PWD"
