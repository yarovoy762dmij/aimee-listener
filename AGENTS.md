# AIMEE Listener — инструкции для разработки

## Назначение и границы

Репозиторий содержит самостоятельный Python Hub и коннекторы для передачи аудио групповых звонков в потоковый ASR. Проект не является частью AIMEE core.

- Не менять `aimee-gateway` или `aimee-device`.
- Не добавлять Session Manager, HTTP API, Dashboard или per-platform ASR policy без отдельного запроса.
- Платформенную работу держать в соответствующем connector; Deepgram и нормализация входящего PCM принадлежат Hub.
- Не считать работу коннектора подтверждённой только потому, что прошли mock/unit-тесты. Отдельно указывать синтетические, интеграционные и live-проверки.
- Не устанавливать новые runtime-зависимости без необходимости и объяснения.

## Карта реализации

- `hub/__main__.py` — точка входа `python -m hub`: CLI, загрузка корневого `.env`, конфигурация запуска, обработка сигналов и graceful shutdown. `hub/main.py` отсутствует; не создавать дублирующую точку входа без запроса.
- `hub/server.py` — реализация класса `Hub`: WebSocket сервер, ключ потока `(platform, room_id, participant.id)`, lifecycle и cleanup.
- `hub/config.py` — единый `Config.from_env()` и валидация.
- `hub/wire.py` — проверка и декодирование бинарных PCM-кадров.
- `hub/session.py`, `hub/vad.py` — очередь участника, временная шкала, VAD, ASR policy, KeepAlive и переподключение.
- `hub/asr/` — интерфейс ASR и Deepgram streaming adapter.
- `hub/sinks.py` — консольный и append-only JSONL output.
- `connectors/common/` — общий Node HubClient, frame encoder и ресэмплинг.
- `connectors/discord/bot.js` — `/join`, `/leave`, `/status`, per-guild voice sessions и stdin shutdown.
- `connectors/discord/connect.js` — Discord receiver, Opus decoding и PCM lifecycle одного receiver.
- `connectors/browser/connect.js` — отдельный Playwright Chromium Worker для выбранной встречи.
- `connectors/browser/telemost/` и `connectors/browser/mtslink/` — отдельные capture pipelines.
- `scripts/supervisor.py` — запуск процессов, readiness, лог-префиксы и упорядоченный shutdown.
- `connectors/file_replay.py` — replay PCM-файлов для проверки Hub.
- `contract/` — JSON Schema внешних сообщений и событий.
- `tests/`, `connectors/**/*.test.js` — автоматические тесты; исследовательские прототипы находятся в `spikes/`.

README описывает команды для пользователя; [текущий технический отчёт](docs/TECHNICAL_REPORT.md) фиксирует архитектурные факты, доказательства и ограничения. Не добавлять параллельные документы с дублирующей картой архитектуры или инструкциями запуска; отдельные исследовательские материалы сохранять только при наличии уникальной актуальной ценности.

## Контракт аудио и lifecycle

- Аудиокадр: uint32 big-endian длины JSON header, JSON UTF-8 и PCM payload в одном WebSocket binary message.
- PCM: mono `pcm_s16le`, 16 kHz; типичный кадр — 320 samples / 20 ms. Не предполагать формат без проверки источника.
- Control-сообщения идут WebSocket text JSON. Участники идентифицируются `participant.id`; `speaker` из Deepgram diarization — отдельная метка распознавания, не замена ID участника.
- `participant_left` завершает поток участника; `room_ended` завершает все потоки комнаты. Hub отдаёт ACK на оба сообщения.
- `participant_joined` сам по себе не открывает ASR. Политика `always` открывает сессию на первом PCM; `on_speech` использует энергетический VAD, preroll и idle close.
- Не менять формат wire-протокола и общие интерфейсы без обновления producer, consumer, схем и тестов.
- При cleanup предотвращать позднюю отправку PCM; cleanup должен быть идемпотентен и не позволять callback старого pipeline трогать новый.

## Безопасность и данные

- Никогда не читать или печатать реальные значения `.env`, токены, ключи, cookies и содержимое транскрипций для диагностики.
- Корневой `.env` содержит секрет Hub/Deepgram; Supervisor намеренно не передаёт секреты коннекторам. Discord credentials загружаются из `connectors/discord/.env`.
- `out/` содержит локальные runtime-данные (в том числе потенциально персональные транскрипции), игнорируется Git и не должен очищаться или включаться в коммиты без явного запроса.
- Не выполнять запись, отправку или live-захват речи без разрешённой встречи и соответствующего согласия.

## Рабочий процесс

1. Перед изменениями проверь `git status --short`, ветку и текущий diff. Сохраняй чужие незакоммиченные правки.
2. Прочитай нужный код и тесты; предложи только узкие изменения, прямо необходимые задаче.
3. Обновляй непосредственно связанную документацию и тесты. Не выдавай тесты с mock за проверку реального Discord/MTS Link/Telemost.
4. Запускай релевантные тесты, затем нужные проверки синтаксиса и `git diff --check`.
5. В итогах перечисляй изменённые файлы, команды/результаты проверок, ограничения и незавершённое.
6. Не делай commit, push, merge, удаление файлов или установку зависимостей без прямого разрешения.

## Проверки (Windows PowerShell, из корня)

Python: `python -m unittest discover -s tests -v`. Установка тестовой extra: `python -m pip install -e ".[test]"`.

Полный набор Node.js tests:

```powershell
node --test connectors\common\resample.test.js connectors\common\hub_client.test.js connectors\browser\shutdown.test.js connectors\browser\mtslink\init.test.js connectors\browser\telemost\init.test.js connectors\discord\connect.test.js connectors\discord\bot.test.js
```

Discord-only shortcut: `npm test --prefix connectors\discord`. Корневой `connectors/package.json` содержит placeholder `test` script, который завершается ошибкой; не использовать его как общий тестовый runner.

Для всех отслеживаемых исходников:

```powershell
$jsFiles = git ls-files | Where-Object { $_ -like '*.js' }
foreach ($file in $jsFiles) { node --check $file; if ($LASTEXITCODE -ne 0) { throw "node --check failed: $file" } }
$pyFiles = git ls-files | Where-Object { $_ -like '*.py' }
foreach ($file in $pyFiles) { python -m py_compile $file; if ($LASTEXITCODE -ne 0) { throw "py_compile failed: $file" } }
git diff --check
```

Основная целевая среда запуска — Windows 11; Node.js для текущих коннекторов должен быть не ниже 22.12. Supervisor не устанавливает зависимости и не перезапускает завершившиеся коннекторы.
