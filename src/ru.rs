//! UI-only localization. Raw diagnostic text and stable protocol/DB codes
//! remain untouched. Unknown messages can be opened in technical details.
pub const UNKNOWN_REASON: &str = "Автоматическая проверка не завершена. Проверьте оригинал и уточните реквизиты.";

pub fn state(code: &str) -> &'static str {
    match code {
        "OPEN" => "Ожидает проверки",
        "RECLASSIFY_PENDING" => "Распознавание",
        "DUPLICATE" => "Договор уже создан",
        "SUBMITTED" => "Передано на проверку",
        "ACKNOWLEDGED" => "Решение получено обработчиком",
        "CREATED" => "Карточка создана",
        "EXISTING" => "Карточка уже существует",
        "NOT_DOCUMENT" => "Проверено — карточка не требуется",
        "VALIDATION_FAILED" => "Ошибка проверки реквизитов",
        "REJECTED" => "Ошибка создания карточки",
        "RECONCILE" => "Требуется сверка результата",
        "DRY_RUN" => "Тест без создания карточки",
        _ => "Неизвестный статус",
    }
}

pub fn reason(raw: &str) -> &str {
    let raw = raw.trim();
    let lower = raw.to_ascii_lowercase();
    let s = lower.as_str();
    // Prefixes also cover diagnostic suffixes such as the offending field,
    // a source identifier, or a previous CRM item ID.
    let translations = [
        ("contract source, party, type, date or suffix mismatch", "Тип документа, стороны, дата или принадлежность к оригиналу не прошли итоговую проверку."),
        ("interrupted create", "Предыдущая операция создания прервана. Требуется сверка с CRM."),
        ("invoice vat missing or unverified", "НДС не распознан или не подтверждён. Уточните по оригиналу."),
        ("invoice vat missing, mixed or unverified", "НДС не подтверждён при прежней обработке. Уточните по оригиналу; для разных ставок выберите «Смешанный»."),
        ("crm vat field missing or ambiguous", "Поле НДС не найдено или неоднозначно в настройках Битрикс24."),
        ("crm vat field not writable single enum", "Поле НДС в Битрикс24 должно быть доступным для записи одиночным списком."),
        ("crm vat option", "Не найден однозначный вариант НДС в списке Битрикс24."),
        ("vat read-back mismatch", "Битрикс24 не подтвердил сохранение ставки НДС."),
        ("invoice bank details unverified:", "Не удалось однозначно подтвердить расчётный счёт поставщика и БИК банка. Требуется ручная проверка."),
        ("invoice bank details incomplete:", "Не заполнены или не распознаны расчётный счёт поставщика и БИК банка."),
        ("excel bank details not source-verified", "Банковские реквизиты не подтверждены исходным файлом Excel."),
        ("ai could not classify invoice", "Не удалось определить, является ли документ счётом на оплату."),
        ("ai did not confirm an invoice", "Повторное распознавание не подтвердило, что документ является счётом на оплату."),
        ("ai invoice requires review by policy", "По настройкам системы счёт подлежит обязательной ручной проверке."),
        ("missing or unverified parties/number/date", "Не заполнены или не подтверждены стороны, номер или дата договора."),
        ("empty text; scanned pdf ocr is not implemented for contracts", "В PDF отсутствует текстовый слой. Автоматическое распознавание сканов договоров не поддерживается."),
        ("no usable original contract text", "Не удалось извлечь текст оригинала договора. Заполните реквизиты вручную."),
        ("no usable text or text exceeds limit", "Текст документа не извлечён или превышает допустимый объём."),
        ("unsupported or unrecognized contract text", "Текст договора не распознан или имеет неподдерживаемый формат."),
        ("contract recognition requires review", "Результат распознавания договора требует ручной проверки."),
        ("ai did not confirm a contract-family document", "Повторное распознавание не подтвердило, что документ является договором, дополнительным соглашением или спецификацией."),
        ("unknown contract type", "Не удалось определить вид договорного документа."),
        ("contract reference mismatch", "Реквизиты основного договора не совпадают с проверенными данными."),
        ("contract source, party, type, date or suffix mismatch", "Не совпадают исходный документ, стороны, тип, дата или параметры проверки."),
        ("multiple invoices", "В файле найдено несколько счетов; автоматическое разделение не удалось подтвердить."),
        ("several invoices detected", "В файле найдено несколько счетов. Сначала необходимо проверить их разделение на отдельные документы."),
        ("split invoice differs", "Реквизиты выделенного счёта не совпадают с оригиналом или не подтверждены банковские данные."),
        ("split invoice requires separate source verification", "Для выделенного счёта необходимо отдельно проверить исходный документ."),
        ("ambiguous multi-invoice", "В исходном файле неоднозначно определены несколько счетов."),
        ("missing invoice_number", "Не указан номер счёта."),
        ("invalid invoice_date", "Дата счёта не распознана или указана некорректно."),
        ("invalid invoice", "Не удалось подтвердить реквизиты счёта."),
        ("invalid document_type", "Тип документа не соответствует счёту на оплату."),
        ("invalid supplier_inn", "Некорректный ИНН поставщика."),
        ("invalid payer_inn", "Некорректный ИНН плательщика."),
        ("supplier and payer inns are identical", "ИНН поставщика и плательщика совпадают."),
        ("payer inn disagrees", "ИНН плательщика отсутствует или не совпадает с данными СБИС."),
        ("supplier inn disagrees", "ИНН поставщика не совпадает с данными СБИС."),
        ("supplier name missing", "Не указано наименование поставщика."),
        ("invalid amount_rub", "Не удалось подтвердить положительную сумму к оплате в рублях."),
        ("invalid amount_kopecks", "Сумма к оплате должна быть положительной."),
        ("invalid currency", "Не подтверждена валюта счёта. Поддерживаются рубли."),
        ("invalid settlement account", "Расчётный счёт поставщика указан некорректно."),
        ("invalid supplier_kpp", "Некорректный КПП поставщика."),
        ("invalid supplier_bik", "Некорректный БИК банка поставщика."),
        ("invalid supplier_account", "Некорректный расчётный счёт поставщика."),
        ("invalid supplier_corr_account", "Некорректный корреспондентский счёт банка."),
        ("invalid contract date", "Дата договора указана некорректно."),
        ("bank details or treasury mapping failed", "Банковские или казначейские реквизиты не прошли проверку."),
        ("missing/invalid invoice attachment", "Не найдено корректное вложение счёта."),
        ("missing exact pdf rendition", "Не найдено соответствующее PDF-представление оригинала или превышен допустимый размер файла."),
        ("invalid excel original", "Исходный файл Excel повреждён или превышает допустимый размер."),
        ("empty/oversized excel text", "Текст Excel отсутствует или превышает допустимый объём."),
        ("missing/incomplete all-sheet excel export", "Не удалось извлечь данные со всех листов Excel."),
        ("empty excel workbook", "Файл Excel не содержит данных."),
        ("xml invoice contradicts manifest", "Содержимое XML не соответствует типу документа в СБИС."),
        ("invoice ai timeout", "Истекло время ожидания распознавания счёта."),
        ("contract ai timeout", "Истекло время ожидания распознавания договора."),
        ("conflicting ai responses", "Получены противоречивые результаты автоматического распознавания."),
        ("conflicting crm responses", "Получены противоречивые ответы Битрикс24. Необходимо сверить ранее созданные карточки."),
        ("invoice create uncertain", "Не удалось подтвердить результат создания счёта. Повторное создание заблокировано до сверки."),
        ("previous invoicecreate", "По этому документу уже отправлялся запрос на создание счёта. Требуется сверка."),
        ("invoice already submitted, split, or original mismatch", "Счёт уже был передан на обработку, разделён или не совпадает с оригиналом. Требуется сверка."),
        ("a contract pipeline has already handled this source", "Этот оригинал уже обрабатывался как договор. Необходимо сверить предыдущий результат."),
        ("this original already has a contract review", "По этому оригиналу уже есть отдельное задание проверки договора."),
        ("this source already has a separate invoice review", "По этому оригиналу уже есть отдельное задание проверки счёта."),
        ("original already registered as contract item", "По этому оригиналу уже создана карточка договора."),
        ("invoice already handled or existing source differs", "Счёт уже обработан или исходный документ отличается от ранее сохранённого."),
        ("invoice appeared concurrently", "Счёт одновременно обработан другим процессом. Требуется сверка."),
        ("could not match exact original and reviewed pdf", "Не удалось однозначно сопоставить PDF с оригиналом из архива СБИС."),
        ("no unique verified original attachment", "В загруженных архивах СБИС не найдено однозначно подтверждённое оригинальное вложение."),
        ("conflicting matched originals", "Найдено несколько несовпадающих оригиналов документа."),
        ("reverse routing supports original", "Повторное распознавание поддерживает только проверенный оригинал PDF или Excel."),
        ("structured invoice xml is not a contract original", "XML счёта нельзя использовать как оригинал договора."),
        ("missing original review context", "Не найдены исходные данные задания ручной проверки."),
        ("recognition source sha mismatch", "Контрольная сумма файла не совпадает с оригиналом."),
        ("invoice attachment hash mismatch", "Контрольная сумма вложения счёта не совпадает с сохранённой."),
        ("original pdf hash", "Контрольная сумма PDF не совпадает с сохранённой."),
        ("missing range identity or pdf rendition sha mismatch", "Не подтверждён исходный диапазон или контрольная сумма PDF."),
        ("review original sha or test suffix mismatch", "Не совпадает контрольная сумма оригинала или параметры тестового задания."),
        ("original contract context mismatch", "Данные исходного договора не совпадают с заданием проверки."),
        ("contract source extension or original sha mismatch", "Не совпадает формат или контрольная сумма оригинала договора."),
        ("reclassification source mismatch", "Исходный документ не совпадает с заданием повторного распознавания."),
        ("reclassified from an existing contract review", "Документ передан на проверку счёта после изменения его типа."),
        ("reviewer confirmed document is not a payable invoice or contract", "Проверяющий подтвердил, что создание счёта или договора не требуется."),
        ("oversized original", "Размер оригинального файла превышает допустимый предел."),
        ("no supported matched active original", "Не найдено подходящее действующее оригинальное вложение."),
        ("ai определил другой вид договора", "Система распознала другой вид договора. Проверьте тип и реквизиты."),
    ];
    for (prefix, translation) in translations {
        if s.starts_with(prefix) { return translation; }
    }
    // Preserve messages that are already Russian, including smoke-test notes
    // and previous warnings. Error text not understood stays available for
    // diagnosis, never presented as a fabricated specific reason.
    if raw.chars().find(|c| c.is_alphabetic()).is_some_and(|c| ('\u{0400}'..='\u{04ff}').contains(&c)) {
        return raw;
    }
    if raw.is_empty() { "Причина проверки не указана." } else { UNKNOWN_REASON }
}

pub fn api_error(code: &str) -> &'static str {
    match code {
        "access_denied" => "Доступ запрещён или сеанс закончился. Войдите в приложение через Битрикс24.",
        "not_found" => "Документ не найден.",
        "state_or_version_conflict" => "Документ уже изменён. Откройте актуальную версию.",
        "database_error" => "Не удалось выполнить операцию с базой данных. Повторите попытку позже.",
        "bitrix_request_failed" => "Не удалось выполнить запрос к Битрикс24.",
        "app_not_installed" => "Приложение ещё не зарегистрировано в Битрикс24.",
        "bitrix_token_expired" => "Токен Битрикс24 истёк. Требуется обновление авторизации.",
        "live_proof_invalid" => "Состояние страницы устарело. Откройте актуальную страницу.",
        "live_origin_invalid" => "Некорректный источник запроса на подключение WebSocket.",
        "live_capacity" => "Слишком много подключений. Повторите попытку позже.",
        "version_invalid" => "Некорректная версия задания.",
        "unknown_document_type" => "Выберите поддерживаемый тип документа.",
        "vat_required" => "Выберите подтверждённую ставку НДС, «Без НДС» или «Смешанный».",
        "invoice_number_required" => "Укажите номер счёта.",
        "invoice_date_invalid" => "Укажите корректную дату счёта в формате ГГГГ-ММ-ДД.",
        "amount_invalid" => "Укажите положительную сумму в копейках целым числом.",
        "currency_not_supported" => "Поддерживается только валюта RUB (российский рубль).",
        "inn_invalid" => "Проверьте ИНН сторон: номер или контрольная сумма некорректны.",
        "same_parties" => "ИНН сторон не должны совпадать.",
        "bank_fields_required" => "Укажите полное название банка, БИК и расчётный счёт получателя.",
        "treasury_fields_invalid" => "Проверьте казначейские реквизиты: для такого счёта необходим ЕКС, корреспондентский счёт должен быть пустым.",
        "bank_checksum_invalid" => "БИК, расчётный или корреспондентский счёт не прошли проверку контрольных цифр.",
        "contract_required_field" => "Заполните номер документа и наименования обеих сторон договора.",
        "date_invalid" => "Проверьте даты документа и основного договора. Формат: ГГГГ-ММ-ДД.",
        "base_number_required" => "Укажите номер основного договора.",
        "date_range_invalid" => "Дата окончания действия не может предшествовать дате начала.",
        "contract_amount_invalid" => "Укажите корректную сумму договора в рублях и копейках.",
        "comment_required" => "Заполните комментарий к проверке (не более 2000 символов).",
        "decision_invalid" => "Некорректное решение по документу.",
        "missing_field" => "В форме отсутствует обязательное поле.",
        "field_too_long" => "Значение поля превышает 4000 символов.",
        "invalid_file_mode" => "Некорректный режим открытия файла.",
        "file_size" => "Не удалось определить размер файла.",
        "filename_invalid" => "Некорректное имя файла.",
        _ => "Не удалось выполнить операцию. Обратитесь к администратору.",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn current_invoice_and_contract_reasons() {
        assert_eq!(reason("Invoice bank details unverified: no unique supplier account/BIC; manual review"),
            "Не удалось однозначно подтвердить расчётный счёт поставщика и БИК банка. Требуется ручная проверка.");
        assert_eq!(reason("AI could not classify invoice"),"Не удалось определить, является ли документ счётом на оплату.");
        assert_eq!(reason("Missing or unverified parties/number/date"),"Не заполнены или не подтверждены стороны, номер или дата договора.");
        assert!(reason("Empty text; scanned PDF OCR is not implemented for contracts").contains("текстовый слой"));
    }
    #[test]
    fn errors_and_states() {
        assert_eq!(state("RECLASSIFY_PENDING"),"Распознавание");
        assert_eq!(state("DUPLICATE"),"Договор уже создан");
        assert!(api_error("bank_checksum_invalid").contains("контрольных цифр"));
        assert!(reason("AI did not confirm an invoice").contains("Повторное"));
        assert!(reason("A contract pipeline has already handled this source: status=CREATED item_id=58").contains("уже обрабатывался"));
    }
    #[test]
    fn fallback_preserves_russian_and_does_not_invent_diagnosis() {
        assert_eq!(reason("В шапке договора не заполнены число и месяц."),"В шапке договора не заполнены число и месяц.");
        assert_eq!(reason("Unknown failure at source <script>"),UNKNOWN_REASON);
        assert_eq!(reason(""),"Причина проверки не указана.");
        assert_eq!(state("UNKNOWN"),"Неизвестный статус");
    }
}
