# OMS5 backlog

- Подготовить oms-portal-ui для public offer pages; OMS5 остается API-владельцем данных.
- Подготовить личный кабинет исполнителя в oms-portal-ui после public offer pages.
- Подготовить oms-admin-ui для смен, исполнителей, назначений и табелей.
- Добавить импорт смен через API OMS5 и действие в oms-admin-ui; QA-скрипт `platform/scripts/generate_and_import.py` пишет в БД напрямую и продуктовым импортом не является.
- Добавить ручное назначение и снятие исполнителя: команды OMS5, проверка прав оператора, публикация `operations.shift.assignment_cancelled` и действие в oms-admin-ui.
- Интегрировать OMS4 для шаблонных offer, assignment, absence и timesheet уведомлений.
- Добавить production CronJob для auto-close незаполненных A20_SOURCING после закрытия отчетного периода.
- Добавить absence review flow с verification_required, verification_reason и уведомлением менеджера; generic closure уже поддерживает failure_reason=absence.
- Добавить проверки пересечения смен, согласования и отчетного периода для timesheets; сейчас hours ограничен диапазоном 0 < hours <= 24.
- Публиковать `operations.timesheet.verified`.
- Добавить аналитику просмотров offer pages.
- Спроектировать конкурс между откликами исполнителей после MVP first accepted wins.
- Добавить срок хранения `operations_outbox` 30 дней и задание очистки: удалять опубликованные строки с `published_at` старше 30 дней пакетами, неопубликованные строки не удалять; предусмотреть настройку срока, индекс под выборку и CronJob или фоновую задачу. Решение зафиксировано в `OMS5-BACK-0004`, реализация очистки в задачу не входила.
