(function () {
  'use strict';
  var status = document.getElementById('review-live');
  if (!status) return;
  var revision = status.dataset.revision;
  var editable = status.dataset.editable === 'true';
  var socket, pending, reconnectTimer, watchdog, failures = 0;
  var dirty = false, stopped = false, navigating = false, stale = false, expired = false;

  function note(text) { status.textContent = text; }
  function stop() {
    stopped = true;
    clearTimeout(reconnectTimer);
    clearTimeout(watchdog);
    if (pending) { pending.abort(); pending = null; }
    var old = socket; socket = null;
    if (old) old.close();
  }
  function navigate(url) {
    if (navigating) return;
    navigating = true;
    stop();
    if (url) window.location.replace(url);
    else window.location.reload();
  }
  function showAction(message, url, label) {
    note(message + ' ');
    var link = document.createElement('a');
    link.href = url;
    link.textContent = label;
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
      stop();
      showAction('Документ изменён другим сотрудником. Ваши данные сохранены в форме; скопируйте их перед переходом.', window.location.href, 'Открыть актуальную версию');
      return;
    }
    note('Получен результат. Обновляем документ…');
    navigate();
  }
  function retry(message) {
    if (stopped) return;
    clearTimeout(watchdog);
    clearTimeout(reconnectTimer);
    note(message + ' Повторное подключение…');
    var delay = Math.min(10000, 500 * Math.pow(2, Math.min(failures++, 5)));
    reconnectTimer = setTimeout(connect, delay);
  }
  function socketTimeout(current, ms, message) {
    clearTimeout(watchdog);
    watchdog = setTimeout(function () {
      if (stopped || socket !== current) return;
      socket = null; current.close();
      retry(message);
    }, ms);
  }
  function validUrl(value) {
    var u = new URL(value, window.location.href);
    if (u.origin !== window.location.origin || u.protocol !== 'https:') throw Error('origin');
    return u;
  }
  async function connect() {
    if (stopped || pending || socket) return;
    var request = new AbortController();
    pending = request;
    var timeout = setTimeout(function () {
      if (pending !== request) return;
      pending = null; request.abort();
      retry('Сервер не выдал билет WebSocket за 10 секунд.');
    }, 10000);
    try {
      // Authenticated HTTPS POST uses cookie + proof rendered in the cabinet.
      // The single-use ticket is sent in the first WebSocket frame, not in
      // the URL or in proxy-dependent subprotocol headers.
      var wsUrl = validUrl(status.dataset.url);
      var ticketUrl = validUrl(status.dataset.ticketUrl);
      if (!/^[a-f0-9]{64}$/.test(status.dataset.ticketProof || '')) throw Error('страница требует обновления');
      var response = await fetch(ticketUrl.href, {
        method: 'POST', credentials: 'same-origin', cache: 'no-store',
        mode: 'same-origin', referrerPolicy: 'origin', redirect: 'error',
        headers: {'Content-Type': 'application/json', 'Accept': 'application/json'},
        body: JSON.stringify({proof: status.dataset.ticketProof}), signal: request.signal
      });
      if (stopped || pending !== request) return;
      if (response.status === 403) { sessionExpired(); return; }
      if (response.status === 400 || response.status === 422) {
        var problem;
        try { problem = await response.json(); } catch (_) {}
        if (stopped || pending !== request) return;
        stop();
        note('WebSocket: ' + (problem && problem.message ? problem.message : 'HTTP ' + response.status + '. Обновите страницу.'));
        return;
      }
      if (!response.ok) throw Error('HTTP ' + response.status);
      var data = await response.json();
      if (stopped || pending !== request) return;
      if (!data || !/^[a-f0-9]{64}$/.test(data.ticket || '')) throw Error('неверный ответ сервера');
      clearTimeout(timeout);
      wsUrl.protocol = 'wss:';
      var current = new WebSocket(wsUrl.href);
      socket = current;
      pending = null;
      var opened = false;
      note('Билет получен. Подключаем WebSocket…');
      socketTimeout(current, 10000, 'Сервер не подтвердил WebSocket Upgrade.');
      current.onopen = function () {
        if (stopped || current !== socket) return;
        opened = true;
        try { current.send(JSON.stringify({type:'authenticate',ticket:data.ticket})); }
        catch (_) { socket = null; current.close(); retry('Не удалось передать билет WebSocket.'); return; }
        note('WebSocket открыт. Проверяем сессию…');
        socketTimeout(current, 12000, 'Нет подтверждения авторизации WebSocket.');
      };
      current.onmessage = function (e) {
        if (stopped || current !== socket || !opened) return;
        var m;
        try { m = JSON.parse(e.data); } catch (_) { return; }
        if (!m || typeof m !== 'object') return;
        if (m.type === 'session_expired') { sessionExpired(); return; }
        if (m.type === 'heartbeat') {
          failures = 0;
          socketTimeout(current, 45000, 'Нет сообщений от WebSocket.');
          return;
        }
        if (m.type !== 'snapshot' || typeof m.revision !== 'string') return;
        failures = 0;
        socketTimeout(current, 45000, 'Нет сообщений от WebSocket.');
        note('Канал обновлений подключён.');
        if (m.revision !== revision) changed();
      };
      current.onerror = function () { /* close is the single reconnect path */ };
      current.onclose = function (e) {
        if (stopped || current !== socket) return;
        socket = null;
        if (e.code === 4001) { sessionExpired(); return; }
        retry((opened ? 'WebSocket закрыт' : 'Билет получен, но WebSocket Upgrade не прошёл') + ' (код ' + e.code + ').');
      };
    } catch (e) {
      if (!stopped && pending === request) {
        pending = null;
        retry('Ошибка подключения WebSocket: ' + e.message + '.');
      }
    } finally {
      clearTimeout(timeout);
      if (pending === request) pending = null;
    }
  }
  if (editable) {
    ['input','change'].forEach(function (name) {
      document.addEventListener(name, function (e) {
        if (e.target.closest && e.target.closest('form.card')) dirty = true;
      });
    });
    document.addEventListener('submit', function (e) {
      if (e.target.matches('form.card')) stop();
    });
  }
  window.addEventListener('pagehide', stop);
  window.addEventListener('pageshow', function (e) {
    if (e.persisted && !navigating && !expired && !stale) { stopped = false; connect(); }
  });
  connect();
})();
