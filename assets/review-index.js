(function () {
    'use strict';
    const base = '/sbis-review/';
    const portal = 'relits.bitrix24.ru';
    const status = document.getElementById('review-login-status');
    function say(text) { if (status) status.textContent = text; }
    let started = false, installing = false;
    function start() {
        if (started) return;
        started = true;
        say('Проверка сотрудника в Битрикс24…');
        BX24.callMethod('user.current', {}, function (result) {
            if (result.error()) { say('Битрикс24 не подтвердил пользователя: ' + String(result.error())); return; }
            const auth = BX24.getAuth();
            if (!auth || !auth.access_token || auth.domain !== portal) { say('Не удалось получить авторизацию нашего портала. Откройте приложение заново.'); return; }
            let options = {};
            try { const info = BX24.placement.info(); options = info && info.options || {}; } catch (_) {}
            const form = document.createElement('form');
            form.method = 'POST'; form.action = base + 'auth/bitrix';
            const values = { DOMAIN: auth.domain, AUTH_ID: auth.access_token, PLACEMENT_OPTIONS: JSON.stringify(options), INSTALL: installing ? '1' : '0' };
            Object.keys(values).forEach(function (key) {
                const input = document.createElement('input'); input.type = 'hidden'; input.name = key; input.value = values[key]; form.appendChild(input);
            });
            document.body.appendChild(form); form.submit();
        });
    }
    if (window.self === window.top) { say('Откройте приложение из меню Битрикс24.'); return; }
    if (typeof BX24 === 'undefined') { say('Не загрузился SDK Битрикс24.'); return; }
    BX24.install(function () { installing = true; });
    BX24.init(function () { start(); });
})();
