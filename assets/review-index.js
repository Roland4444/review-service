// Client bootstrap for Bitrix24. Inspired by BX24.init + user.current example.
// The login/email obtained in JavaScript is ONLY for display. Authentication
// is completed by the Rust server calling user.current independently.
(function () {
  'use strict';
  var status = document.getElementById('status');
  var help = document.getElementById('help');
  var stopped = false;
  var timeout = null;

  function fail(message) {
    if (stopped) return;
    stopped = true;
    if (timeout) clearTimeout(timeout);
    status.textContent = message;
    help.textContent = 'Откройте приложение в Bitrix24. Если вход не завершается, проверьте настройки iframe и cookie для сайта приложения.';
  }

  function step(label) {
    if (stopped) return;
    if (timeout) clearTimeout(timeout);
    status.textContent = label;
    timeout = setTimeout(function () { fail('Тайм-аут: ' + label); }, 30000);
  }

  function redirectToReview(auth) {
    step('Серверная проверка пользователя (POST /auth/bitrix)');
    // Never trust a user ID, email or login supplied by browser JavaScript.
    // Rust checks the OAuth token against the configured Bitrix24 portal.
    fetch('/sbis-review/auth/bitrix', {
      method: 'POST', credentials: 'same-origin',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ domain: auth.domain, access_token: auth.access_token })
    }).then(function (response) {
      if (!response.ok) throw new Error('HTTP ' + response.status);
      return response.json();
    }).then(function (data) {
      if (!data.ok) throw new Error('Bitrix24 не подтвердил личность');
      if (stopped) return;
      stopped = true;
      clearTimeout(timeout);
      // Stay inside the Bitrix24 iframe, now backed by a verified server cookie.
      var target = '/sbis-review/cabinet';
      try {
        var info = BX24.placement.info();
        var options = info && info.options;
        if (typeof options === 'string') options = JSON.parse(options);
        if (options && options.review_id) target += '?review_id=' + encodeURIComponent(options.review_id);
      } catch (_) { /* ordinary menu launch */ }
      window.location.replace(target);
    }).catch(function (err) { fail('Ошибка входа: ' + err.message); });
  }

  if (window.self === window.top) { fail('Запустите приложение из меню Bitrix24.'); return; }
  if (typeof BX24 === 'undefined' || !BX24) { fail('Библиотека Bitrix24 не загрузилась.'); return; }
  step('Ожидание BX24.init — данные родительского фрейма');

  // First-user installation must complete before init callbacks are released.
  try {
    BX24.install(function () {
      if (stopped) return;
      step('Первый запуск: BX24.installFinish');
      try { BX24.installFinish(); }
      catch (_) { fail('Не удалось завершить первый запуск (BX24.installFinish).'); }
    });
    BX24.init(function () {
    if (stopped) return;
    step('Получение сотрудника: user.current');
    // Also complete the portal-wide installation wizard if this is its page.
    try { BX24.installFinish(); }
    catch (_) { fail('Ошибка завершения установки приложения.'); return; }
    BX24.callMethod('user.current', {}, function (result) {
      if (stopped) return;
      if (result.error()) { fail('Bitrix24 не вернул текущего сотрудника.'); return; }
      var user = result.data() || {};
      var login = user.EMAIL || user.PERSONAL_PHONE || user.PHONE || user.LOGIN || user.ID;
      status.textContent = 'Проверяем доступ сотрудника: ' + (user.NAME || login || 'Bitrix24') + '…';
      var auth = BX24.getAuth();
      if (!auth || !auth.access_token || !auth.domain) {
        fail('Нет действующих данных авторизации Bitrix24. Переоткройте приложение.');
        return;
      }
      redirectToReview(auth);
    });
    });
  } catch (_) { fail('Ошибка инициализации SDK Bitrix24.'); }
})();
