# Review Service 0.3.9 — исправление авторизации и WebSocket

Диагностика от 16.12.2026: сервис активен, /health HTTP 200; в журнале
REVIEW_WS_REJECT reason=ticket_origin_or_header и
[B24] user.current HTTP 401 Unauthorized code=expired_token.

Это две отдельные ошибки. Браузер получает новый OAuth-токен у SDK
Bitrix24 при expired_token, затем повторяет серверную авторизацию один раз.
Сервер больше не маскирует expired_token под HTTP 502.

Обмен Lisp ↔ Rust не меняется: RabbitMQ/Protobuf. WebSocket — только для UI.
Авторизованная HTML-страница содержит отдельный proof, привязанный к сессии
и конкретному документу/списку. Браузер POST-ом с JSON и cookie получает
одноразовый билет. Отсутствие Origin или Origin:null не отменяет проверок
cookie, proof, действующей сессии и разрешённого пользователя. Явно чужой
Origin и дублирующий Origin по-прежнему отклоняются. CORS не разрешён.
Билет действителен 30 секунд, хранится по хешу и передаётся первым
сообщением WSS, не в URL и не в subprotocol. До проверки билета сервер
не отправляет ни состояние документа, ни данные пользователя. Не больше
16 одновременно неавторизованных сокетов, срок авторизации 8 секунд.
Действующая сессия проверяется повторно и во время работы WebSocket.

## Установка

Обновите содержимое review-service, сохраните реальный .env, данные и
настройки systemd. На сервере:

    cd ~/rust/review-service && cargo test --release && cargo build --release && sudo systemctl restart sbis-review.service

Закройте старые вкладки приложения, заново откройте приложение из Bitrix24.
Lisp и другие сервисы не перезапускать. Очереди не очищать.

## Проверка

    sudo journalctl -u sbis-review.service -f | grep --line-buffered -E 'REVIEW_WS|\[B24\]'

Последовательность событий при открытии списка или документа:
- REVIEW_WS_TICKET — выдан билет.
- REVIEW_WS_TICKET_HTTP status=200 — HTTPS POST успешен.
- REVIEW_WS_HTTP status=101 — согласован Upgrade.
- REVIEW_WS_UPGRADED — открыт сокет.
- REVIEW_WS_AUTHENTICATED — билет и сессия подтверждены.
- REVIEW_WS_READY — отправлено начальное состояние.
- REVIEW_WS_PUSH — изменение состояния передано браузеру после коммита.

Если есть TICKET, но нет REVIEW_WS_HTTP, Upgrade не дошёл до Rust.
Если HTTP 400/426 на /live, проверить Upgrade, Connection и HTTP/1.1.
Если REJECT ticket_proof_invalid, открыть заново актуальную страницу;
другая вкладка могла обновить общую cookie.
Если ticket_cookie_missing/session_invalid, проверить доступ к кабинету.
Если upgrade_foreign_origin, проверить, каким образом reverse proxy передаёт Origin.
Не включать CORS и не отключать проверки сессии.

В Network: /live/ticket HTTP 200, /live HTTP 101/Pending, затем Frames;
не присылать содержимое билета, proof, Cookie, OAuth-токены или исходники документов.

Существующая секция Nginx location = /sbis-review/live должна проксировать
на 127.0.0.1:8091/live через HTTP/1.1 с Upgrade/Connection, как раньше.
Если она уже настроена, менять её не нужно. Никаких новых переменных
окружения, миграций PostgreSQL и изменений Lisp.

## Тесты

node tests/review-live.test.js
node tests/review-index.test.js
node tests/review-live-wire.test.js  # Node 22+, HTTP + WebSocket loopback с mock backend
cargo test --release

Изолированные JS-тесты проверяют вход, обновление OAuth, получение
одноразового билета, отправку первой WS-команды, переподключение и защиту
несохранённой формы. Rust-тесты проверяют scope/одноразовость/срок действия
билета, proof и обработку Origin. Реальное закрытое окружение
Bitrix24/Nginx требуется проверять на сервере.
