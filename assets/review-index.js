(function () {
  'use strict';
  var status = document.getElementById('status');
  var help = document.getElementById('help');
  var stopped = false, started = false, finished = false, refreshedOnce = false, timer;
  function fail(message) {
    if (stopped) return;
    stopped = true;
    clearTimeout(timer);
    status.textContent = message;
    help.textContent = 'Переоткройте приложение из меню Bitrix24. При ошибке серверной проверки обратитесь к администратору.';
  }
  function step(label) {
    clearTimeout(timer);
    status.textContent = label;
    timer = setTimeout(function () { fail('Тайм-аут: ' + label); }, 30000);
  }
  function valid(auth) { return auth && auth.access_token && auth.domain; }
  function refreshAndLogin() {
    if (stopped) return;
    if (refreshedOnce || typeof BX24.refreshAuth !== 'function') { fail('Не удалось обновить токен Битрикс24. Переоткройте приложение.'); return; }
    refreshedOnce = true;
    step('Обновление авторизации Bitrix24…');
    try {
      BX24.refreshAuth(function (refreshed) {
        if (stopped) return;
        try {
          var auth = valid(refreshed) ? refreshed : BX24.getAuth();
          if (!valid(auth)) { fail('Bitrix24 не передал данные авторизации после обновления.'); return; }
          started = false;
          login(auth);
        } catch (_) { fail('Не удалось получить обновлённый токен.'); }
      });
    } catch (_) { fail('Не удалось обновить токен Битрикс24.'); }
  }
  function login(auth) {
    if (stopped || started) return;
    if (!valid(auth)) { fail('Bitrix24 не передал данные авторизации.'); return; }
    started = true;
    step('Серверная проверка сотрудника…');
    fetch('/sbis-review/auth/bitrix', {
      method: 'POST', credentials: 'same-origin',
      headers: {'Content-Type': 'application/json'},
      body: JSON.stringify({domain: auth.domain, access_token: auth.access_token})
    }).then(async function (response) {
      if (!response.ok) {
        if (response.status === 401) {
          var error;
          try { error = await response.json(); } catch (_) {}
          if (error && error.error === 'bitrix_token_expired') {
            refreshAndLogin();
            return null;
          }
        }
        throw new Error('HTTP ' + response.status);
      }
      return response.json();
    }).then(function (data) {
      if (stopped || data === null) return;
      if (!data.ok) throw new Error('Сервер не подтвердил вход');
      var target = '/sbis-review/cabinet';
      var direct;
      try { direct = new URLSearchParams(window.location.search || '').get('review_id'); } catch (_) {}
      if (direct && /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/i.test(direct)) {
        target += '?review_id=' + encodeURIComponent(direct);
      } else {
        try {
          var info = BX24.placement.info(), options = info && info.options;
          if (typeof options === 'string') options = JSON.parse(options);
          if (options && options.review_id) target += '?review_id=' + encodeURIComponent(options.review_id);
        } catch (_) {}
      }
      stopped = true;
      clearTimeout(timer);
      window.location.replace(target);
    }).catch(function (err) { fail('Ошибка серверной авторизации: ' + err.message); });
  }
  function finish() {
    if (finished) return;
    finished = true;
    BX24.installFinish();
  }
  if (window.self === window.top) { fail('Откройте приложение внутри Bitrix24.'); return; }
  if (typeof BX24 === 'undefined') { fail('SDK Bitrix24 не загрузился.'); return; }
  step('Подключение к Bitrix24…');
  try {
    BX24.install(function () { if (!stopped) finish(); });
    BX24.init(function () {
      if (stopped || started) return;
      try {
        finish();
        var auth = BX24.getAuth();
        if (valid(auth)) { login(auth); return; }
        refreshAndLogin();
      } catch (_) { fail('Ошибка получения авторизации Bitrix24.'); }
    });
  } catch (_) { fail('Ошибка инициализации SDK Bitrix24.'); }
})();
