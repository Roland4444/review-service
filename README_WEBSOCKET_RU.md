# Исправление WebSocket 0.3.6

Обмен Common Lisp ↔ Rust оставлен на RabbitMQ/Protobuf. WebSocket используется только для браузерного интерфейса. Это не переход на опрос AJAX. Обычный HTTPS POST нужен только для авторизации нового соединения.

Предыдущая реализация ожидала partitioned-cookie в запросе Upgrade. Она может отсутствовать внутри iframe Bitrix24. Снимок DevTools показывает быстро завершающиеся запросы без 101, но не определяет, где именно оборвался Upgrade. Новая версия исключает зависимость от cookie в Upgrade и фиксирует точку отказа.

## Обновление существующего сервера

Скопируйте содержимое папки review-service поверх существующего проекта (либо обновите через свой Git). Не заменяйте .env и БД. На сервере:

    cd /home/administrator/rust/review-service && cargo test --release && cargo build --release && sudo systemctl restart sbis-review.service

Переоткройте приложение в Битрикс24 или нажмите Ctrl+F5 один раз. Lisp, Ollama, Bitrix-сервис не перезапускать. Очереди не очищать, прежний прогон не повторять ради проверки WebSocket.

## Контроль

    sudo journalctl -u sbis-review.service -f | grep --line-buffered REVIEW_WS

Ожидается:
- REVIEW_WS_TICKET — авторизованный HTTPS POST /sbis-review/live/ticket, HTTP 200.
- REVIEW_WS_HTTP status=101 — Rust разрешил Upgrade.
- REVIEW_WS_UPGRADED — Rust получил открытый сокет.
- REVIEW_WS_READY — отправлено начальное состояние.
- REVIEW_WS_PUSH — изменение состояния передано браузеру после коммита.

В DevTools → Network: сначала live/ticket (Fetch/XHR) со статусом 200, потом live (Socket) со статусом 101/Pending. Снимок и heartbeat идут через WebSocket. После ответа Lisp через RabbitMQ браузер автоматически показывает актуальный статус с помощью уже реализованного обновления страницы; несохранённые поля не перезаписываются.

Если есть TICKET, но нет REVIEW_WS_HTTP — запрос Upgrade не дошёл до Rust. Проверить внешний прокси и nginx.
Если HTTP 400/426 — проверить Upgrade, Connection и HTTP/1.1.
Если REJECT reason=upgrade_origin — не совпадает публичный Origin; не ослаблять проверку.
Если missing_or_invalid_subprotocol — проверить передачу Sec-WebSocket-Protocol прокси и новую версию JS.
Если HTTP 101, но браузер не подключён — проверить ответ Upgrade на внешнем прокси (в т.ч. Sec-WebSocket-Protocol: sbis-review.v1).
Если TICKET отсутствует, смотреть POST live/ticket в Network и REVIEW_WS_REJECT.

## Nginx

Если уже настроено точное location = /sbis-review/live, не устанавливайте его повторно. Проверка:

    sudo nginx -T 2>&1 | grep -A18 'location = /sbis-review/live'

Если секции нет, готовая секция находится в deploy/nginx-websocket-location.conf. Включите её внутрь каждого соответствующего действующего server {} (например, include /etc/nginx/snippets/sbis-review-websocket.conf;), не дублируя существующий location. Затем sudo nginx -t && sudo systemctl reload nginx. Обычный /sbis-review/ должен по-прежнему проксировать /live/ticket в порт 8091. Явное перенаправление Origin и Sec-WebSocket-Protocol в образце — для диагностики; обычно nginx передаёт их и без этих строк.

Не раскрывайте билеты, cookie, токены или содержимое POST в логах/скриншотах. Билет одноразовый, хранится в памяти по хешу, привязан к действующей сессии и конкретному документу или списку. Он действителен 30 секунд, не заменяет авторизацию на остальные запросы и не снимает проверки Origin/списка пользователей. Каждое переподключение получает новый билет. Новых переменных окружения и миграций нет.
