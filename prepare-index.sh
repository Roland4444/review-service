#!/bin/bash
set -euo pipefail
cd -- "$(dirname -- "$0")"
source_html="${1:-}"
if [[ -z "$source_html" ]]; then
    for p in "$HOME/rust/idcontrol/assets/bitrix-client.html" "$HOME/id-control-axum/assets/bitrix-client.html" "$HOME/idcontrol/assets/bitrix-client.html"; do
        if [[ -f "$p" ]]; then source_html="$p"; break; fi
    done
fi
if [[ ! -f "$source_html" ]]; then
    echo 'Не найден assets/bitrix-client.html в ID-Control. Укажите его путь аргументом.' >&2
    exit 1
fi
mkdir -p assets
# Copy real login markup and style from ID-Control, remove its old authentication JS.
# Only this new service is written; ID-Control remains untouched.
perl -0777 -pe 's{<script\b[^>]*>.*?</script\s*>}{}gis; s{ID[ -]Control}{СБИС — ручная проверка}gi; s{(<body\b[^>]*>)}{$1<div id="review-login-status" role="status" style="padding:16px;text-align:center">Подключение к Битрикс24…</div>}i; s{</body\s*>}{<script src="https://api.bitrix24.com/api/v1/"></script><script src="/sbis-review/assets/review-index.js"></script></body>}i;' "$source_html" > assets/index.html.tmp
grep -q 'id="review-login-status"' assets/index.html.tmp
grep -q '/sbis-review/assets/review-index.js' assets/index.html.tmp
mv assets/index.html.tmp assets/index.html
printf 'INDEX: %s -> %s/assets/index.html\n' "$source_html" "$PWD"
