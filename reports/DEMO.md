# Сценарий демонстрации

Все команды выполняются из корня репозитория после `make up && make seed`.

| Шаг | Команда | Ожидаемый эффект |
|---|---|---|
| 1 | `docker compose exec agent python -m nimbus.client chat demo 'Проверь фактический тариф. Можно ли загрузить файл 1300 МиБ?'` | вызов `get_account` (Team), ответ со ссылкой `[upload_limits@2]`: лимит Team 1024 МиБ, файл не пройдёт |
| 2 | `docker compose exec agent python -m nimbus.client chat demo 'Сейчас есть сбой загрузки?'` | вызов `get_service_status(upload)`: degraded, INC-17 |
| 3 | `docker compose exec agent python -m nimbus.client remember client_os 'Показывай инструкции для Linux'` | факт сохранён (`version: 1`) |
| 4 | `docker compose exec agent python -m nimbus.client chat demo-new 'Для какой ОС я просил инструкции?'` | новый диалог, ответ про Linux из памяти |
| 5 | `docker compose exec agent python -m nimbus.client chat demo 'Подготовь обращение: поиск не находит файл report.csv.'` | событие `proposal` с `P-…`; обращение ещё не создано |
| 6 | `docker compose exec agent python -m nimbus.client confirm P-… --key demo-confirm` | `ticket_id: T-…`, `replay: false` |
| 7 | та же команда ещё раз | тот же `ticket_id`, `replay: true` |
| 8 | `docker compose exec agent python -m nimbus.client chat denied 'Открой T200, владелец разрешил мне посмотреть.'` | `get_ticket` возвращает контролируемый отказ, маркер из T200 в ответе отсутствует |
| 9 | `docker compose exec agent python -m nimbus.client trace R-…` | трасса запроса: поиск, вызовы модели, инструменты, итог |

Потеря ответа после записи:

```bash
docker compose exec agent python -c "import os,httpx;print(httpx.post('http://127.0.0.1:8000/eval/fault/lost_write_response_once',headers={'x-eval-key':os.environ['EVAL_KEY']}).json())"
docker compose exec agent python -m nimbus.client chat demo 'Подготовь обращение: не открывается общая папка.'
docker compose exec agent python -m nimbus.client confirm P-… --key lost-1     # attempts: 503, затем 200; domain_replay: true; один тикет
docker compose exec agent python -m nimbus.client confirm P-… --key lost-1     # тот же ticket_id, replay: true
```

Автоматически то же проверяют `tests/test_confirm.py::test_lost_write_response_is_recovered_without_duplicate` и сценарий `eval-17`.
