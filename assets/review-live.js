(function () {
  'use strict';
  var status = document.getElementById('review-live');
  if (!status) return;
  var revision = status.dataset.revision;
  var editable = status.dataset.editable === 'true';
  var socket, reconnectTimer, watchdog, failures = 0;
  var dirty = false, stopped = false, navigating = false, stale = false, expired = false;

  function note(text) { status.textContent = text; }
  function stop() {
    stopped = true;
    clearTimeout(reconnectTimer);
    clearTimeout(watchdog);
    if (socket) socket.close();
  }
  function navigate(url) {
    if (navigating) return;
    navigating = true;
    stop();
    if (url) window.location.replace(url);
    else window.location.reload(); // GET only; never resubmit a form
  }
  function showAction(message, url, label) {
    note(message + ' ');
    var link = document.createElement('a');
    link.href = url;
    link.textContent = label;
    // Explicit navigation only when the user has unsaved changes.
    link.addEventListener('click', function (e) {
      if (!window.confirm('Несохранённые изменения будут потеряны. Продолжить?')) e.preventDefault();
    });
    status.appendChild(link);
  }
  function sessionExpired() {
    expired = true;
    stop();
    if (dirty) {
      showAction('Сеанс закончился. Скопируйте введённые данные перед повторным входом.', status.dataset.login, 'Войти снова');
    } else {
      note('Восстанавливаем авторизацию…');
      navigate(status.dataset.login);
    }
  }
  function changed() {
    stale = true;
    if (editable && dirty) {
      showAction('Документ изменён другим сотрудником. Ваши данные сохранены в форме; скопируйте их перед переходом.', window.location.href, 'Открыть актуальную версию');
      return;
    }
    note('Получен результат. Обновляем документ…');
    navigate();
  }
  function alive() {
    clearTimeout(watchdog);
    // Browser receives JSON heartbeat, not just protocol ping.
    watchdog = setTimeout(function () { if (!stopped && socket) socket.close(); }, 45000);
  }
  function retry() {
    if (stopped) return;
    clearTimeout(watchdog);
    if (!stale && !expired) note('Связь прервана. Переподключаемся автоматически…');
    // Upgrade errors have no HTTP status in WebSocket API. Check authorization
    // only on disconnect; reconnect uses authoritative SQL snapshot.
    fetch(status.dataset.sessionUrl, {credentials: 'same-origin', cache: 'no-store'})
      .then(function (r) { if (!stopped && r.status === 403) sessionExpired(); })
      .catch(function () {});
    var delay = Math.min(10000, 500 * Math.pow(2, Math.min(failures++, 5)));
    reconnectTimer = setTimeout(connect, delay);
  }
  function connect() {
    if (stopped) return;
    var current;
    try {
      var u = new URL(status.dataset.url, window.location.href);
      if (u.origin !== window.location.origin || u.protocol !== 'https:') throw Error('origin');
      u.protocol = 'wss:';
      current = new WebSocket(u.href);
      socket = current;
    } catch (_) {
      note('Не удалось подключить защищённый канал обновлений.');
      retry();
      return;
    }
    alive();
    current.onopen = function () {
      if (stopped || current !== socket) return;
      alive();
      if (!stale) note('Канал обновлений подключён.');
    };
    current.onmessage = function (e) {
      if (stopped || current !== socket) return;
      var m;
      try { m = JSON.parse(e.data); } catch (_) { return; }
      if (!m || typeof m !== 'object') return;
      if (m.type === 'session_expired') { sessionExpired(); return; }
      if (m.type === 'heartbeat') { failures = 0; alive(); return; }
      if (m.type !== 'snapshot' || typeof m.revision !== 'string') return;
      failures = 0;
      alive();
      if (m.revision !== revision) changed();
    };
    current.onerror = function () { /* close is the single reconnect path */ };
    current.onclose = function (e) {
      if (stopped || current !== socket) return;
      if (e.code === 4001) { sessionExpired(); return; }
      retry();
    };
  }
  if (editable) {
    ['input','change'].forEach(function (name) {
      document.addEventListener(name, function (e) {
        if (e.target.closest && e.target.closest('form.card')) dirty = true;
      });
    });
    // Never refresh during a user-initiated POST/redirect.
    document.addEventListener('submit', function (e) {
      if (e.target.matches('form.card')) stop();
    });
  }
  window.addEventListener('pagehide', stop);
  window.addEventListener('pageshow', function (e) {
    // BFCache restored pages have a closed socket and possibly stale HTML.
    if (e.persisted && !navigating && !expired) { stopped = false; connect(); }
  });
  connect();
})();
