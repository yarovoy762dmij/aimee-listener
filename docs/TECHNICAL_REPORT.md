# AIMEE Listener — технический отчёт

Состояние репозитория: ветка `docs/documentation-audit`, Windows PowerShell worktree, 14 декабря 2026. Отчёт отражает код и доступные локальные артефакты на момент аудита; live-метрики ниже отдельно помечены по источнику. Текст транскрипций и значения секретов при подготовке не читались и в отчёт не включены.

## Краткий вывод

Репозиторий реализует автономный Python Hub, общий WebSocket-контракт, Discord connector, два Browser capture-пути, Deepgram streaming adapter и Python Supervisor для запуска выбранных процессов. Аудиопуть завершён до локального JSONL/консоли; интеграции с `aimee-gateway` и `aimee-device` нет.

Discord — основной реализованный и протестированный сценарий. Его connector получает отдельные аудиопотоки участников, передаёт каждый поток в Hub и далее в Deepgram. Discord audio receive через DAVE зафиксирован как успешный в настоящем голосовом вызове. Доступная запись live-прогона сообщает 1 590 входных кадров, два открытия ASR и десять финальных транскрипций. В текущем `out/transcripts.jsonl` лежит накопленный снимок от нескольких запусков, поэтому его агрегаты не следует выдавать за этот единичный прогон.

MTS Link и Яндекс Телемост исследовались и имеют реализованные Browser Connector-пути. В коде каждый входящий WebRTC audio track передаётся в Hub как participant с ID вида `track:<trackId>`. При тестировании обеих площадок в проверенных конфигурациях был получен смешанный входящий аудиопоток, а не отдельные дорожки по людям. Это наблюдение относится к проведённым тестам и не является утверждением о принципиальной невозможности раздельных дорожек во всех режимах, встречах или будущих версиях платформ. Тимлид принял решение не использовать MTS Link и Телемост в целевом сценарии; коннекторы и результаты исследования сохраняются в репозитории как исторический и исследовательский материал.

## Архитектурная карта

| Область | Файлы | Ответственность |
|---|---|---|
| Точка входа Hub | `hub/__main__.py` | Точка входа `python -m hub`: CLI, загрузка `.env`, конфигурация запуска, обработка сигналов и graceful shutdown; `hub/main.py` отсутствует |
| WebSocket и lifecycle | `hub/server.py`, `hub/wire.py` | Реализация класса `Hub`, валидация control/audio сообщений, маршрутизация по `(platform, room_id, participant.id)`, ACK, закрытие потоков |
| Конфигурация Hub | `hub/config.py` | `Config.from_env()` и валидация |
| Обработка участника и ASR policy | `hub/session.py`, `hub/vad.py` | Очередь PCM, timestamps/gaps, Energy VAD, открытие/закрытие ASR, KeepAlive и retry |
| Deepgram | `hub/asr/base.py`, `hub/asr/deepgram.py` | Отдельная потоковая ASR-сессия на Hub-поток, обработка Results/metadata/diarization |
| Вывод событий | `hub/sinks.py` | Console и append-only JSONL sinks |
| Общий Node-клиент | `connectors/common/hub_client.js`, `connectors/common/wire.js`, `connectors/common/resample.js` | Lifecycle, ACK, аудиокадр, PCM преобразования |
| Discord | `connectors/discord/bot.js`, `connectors/discord/connect.js` | Slash-команды, voice session на guild, Opus receive/decode, participant lifecycle |
| Telemost | `connectors/browser/connect.js`, `connectors/browser/telemost/init.js` | Playwright Worker, `RTCPeerConnection` track interception, AudioWorklet и PCM |
| MTS Link | `connectors/browser/connect.js`, `connectors/browser/mtslink/init.js` | Отдельный Worker и ScriptProcessor pipeline для входящих audio tracks |
| Оркестрация | `scripts/supervisor.py` | Preflight, один Hub, Workers, readiness, логирование, graceful shutdown и аварийный fallback |
| Контракты | `contract/*.schema.json` | Схемы аудиокадра, lifecycle и transcript |
| Локальная проверка | `connectors/file_replay.py`, `tools/mock_deepgram.py`, `tests/`, `connectors/**/*.test.js` | WAV/PCM replay, mock ASR, unit/integration tests |
| Эксперименты | `spikes/` | Отдельные исследовательские скрипты; не считать автоматически частью продукта |

Supervisor загружает конфигурацию тем же `load_project_env()` и `Config.from_env()`, затем применяет CLI-переопределения. Он запускает Hub с `python -u -m hub`, чтобы события ConsoleSink не буферизовались при перенаправленном stdout. Hub readiness требует сигнала от Hub и успешной TCP-проверки. Коннекторы запускаются отдельными процессами и получают рассчитанный `HUB_URL`, но не секреты Hub. По Ctrl+C Supervisor передаёт `shutdown` Workers, ожидает их, затем останавливает Hub последним; Worker сам по себе не перезапускается.

## Аудиоконтракт и обработка

### Wire-формат

Один WebSocket binary message содержит:

1. `uint32` big-endian длины JSON header;
2. JSON UTF-8;
3. PCM payload.

Header содержит версию `v: 1`, платформу, комнату, участника, `t_capture_ms`, `seq` и audio metadata. Поддерживаемый payload — `pcm_s16le`, mono, 16 000 Hz; `audio.samples * 2` должен совпадать с длиной payload. Обычный кадр — 320 samples / 640 байт / 20 ms. Control-сообщения идут WebSocket text JSON. Hub ACK-ает `participant_left` и `room_ended`.

`participant.id` задаётся connector-ом и служит ключом потока; Deepgram `words[].speaker`/`segments[].speaker` — отдельная diarization метка. Не следует трактовать их как один и тот же идентификатор.

### ASR policy, подтверждённая исходниками

- Значение по умолчанию — `on_speech`. Energy VAD оценивает сигнал, а не семантику речи; поэтому тихая речь может не пересечь порог. Перед открытием ASR удерживается preroll 500 ms. После 25 s без обнаруженной речи Hub закрывает ASR-сессию, но participant stream может оставаться активным.
- `always` не открывает ASR на одном `participant_joined`: открытие происходит на первом PCM-кадре. После открытия тишина сама по себе не закрывает ASR; Hub поддерживает его KeepAlive (по умолчанию каждые 4 s), пока жив participant stream.
- При разрыве временной шкалы до 3 000 ms Hub вставляет тишину и увеличивает `gaps_filled`; это не доказательство потери звуковых пакетов. Более длинный разрыв закрывает ASR stream, увеличивает `gaps_restarted` и создаёт новый stream согласно выбранной policy и текущему VAD.
- `participant_left`, `room_ended`, разрыв connector WebSocket и остановка Hub закрывают соответствующие ASR-сессии.
- Временные ошибки ASR приводят к retry с backoff; авторизационная ошибка Deepgram считается fatal для данного participant stream.

Для MTS Link и Telemost пользовательский рабочий сценарий рекомендует `--policy always`, поскольку тихая речь может пропускаться энергетическим VAD. Это не меняет глобальное значение по умолчанию. При длительно активной тишине после первого PCM возможны дополнительные ASR-затраты; политику и стоимость по платформам этот отчёт не меняет.

## Платформы и capture

| Источник | Реализация | Идентификация | Что подтверждено и что неизвестно |
|---|---|---|---|
| Discord | Voice receiver, Opus Decoder, resample в 16 kHz mono; `/join`, `/leave`, `/status` в `bot.js` | Platform user ID; один голосовой канал на guild в каждый момент, разные guild имеют независимые sessions | Исследовательская запись от 06.12.2026 отмечает live-звук двух пользователей в одной комнате как проверенный. Локальный JSONL также содержит два разных `participant.id` в одном прогоне. Это операторская запись, не автоматический live-тест; несколько независимых комнат одновременно не проверялись |
| Яндекс Telemost | Playwright Chromium; входящий `track.kind === "audio"`; AudioContext на 48 kHz, AudioWorklet, усреднение 3:1 и выдача PCM-кадров | `track:<id>`, `id_source: track_index`; отображаемое имя — короткий track ID | Кодовый путь реализован. В проведённом тесте получен смешанный входящий поток, а не отдельные дорожки участников; track→человек не подтверждён. Это результат одной проверенной конфигурации, не общий вывод о платформе |
| MTS Link | Playwright Chromium; входящий audio track; AudioContext на 48 kHz, ScriptProcessorNode, mono PCM16/16 kHz | `track:<id>`, `id_source: track_index` | Кодовый путь реализован. В проведённом тесте получен смешанный входящий поток, а не отдельные дорожки участников; track→человек не подтверждён. Это результат одной проверенной конфигурации, не общий вывод о платформе. Cleanup привязан к окончанию track и shutdown Worker |
| File replay | `connectors/file_replay.py` | Указанный при запуске participant ID/name | Используется для воспроизводимой проверки Hub; не является проверкой platform connector |

Browser Workers открывают отдельные окна Chromium; пользователь входит в комнату вручную. Видеотреки не передаются в Hub. Код рассматривает входящие аудиотреки, однако сервер платформы может отдавать общий микс; в таком случае отдельная атрибуция к людям не гарантируется. Track ID не является подтверждённым platform user ID. Нет автоматического входа, persistent browser profile, headless-режима, CAPTCHA/MFA обхода или автоматического восстановления Worker. Telemost дополнительно останавливает per-track pipelines при закрытии или ошибке peer connection; MTS Link init обрабатывает окончание track, а shutdown Worker завершает всю Hub-сессию.

В коде Discord Connector lifecycle `speaking.start` защищён активной записью pipeline до асинхронного разрешения участника; уход во время resolve инвалидирует pipeline; поздние callbacks не должны очищать новый pipeline участника. Browser init отправляет lifecycle event при завершении track; Telemost также обрабатывает закрытие/ошибку peer connection, а MTS Link закрывает общую сессию при shutdown Worker. Эти assertions тестируются с fake WebRTC/receiver объектами, а не заменяют реальный звонок.

### Статус платформ и решение по целевому сценарию

| Платформа | Реализация в исходном коде | Результат тестирования | Статус в целевом сценарии |
|---|---|---|---|
| Discord | Реализован voice connector: подписка на каждого говорящего, декодирование Opus, ресэмплинг и отдельный `participant.id` | Основной live-сценарий протестирован: отдельные потоки участников переданы на транскрибацию | Используется как целевой сценарий |
| Яндекс Телемост | Реализован Browser Connector: перехват входящих WebRTC tracks и передача PCM в Hub | В проведённом тесте получен смешанный аудиопоток; отдельные дорожки участников не наблюдались | Исключён из целевого сценария решением тимлида; код и результаты исследования сохранены |
| MTS Link | Реализован Browser Connector: перехват входящих WebRTC tracks и передача PCM в Hub | В проведённом тесте получен смешанный аудиопоток; отдельные дорожки участников не наблюдались | Исключён из целевого сценария решением тимлида; код и результаты исследования сохранены |

Решение относится к текущему продукту и протестированным конфигурациям. Оно не утверждает, что MTS Link или Телемост не способны выдавать раздельные дорожки при иных настройках, типах встреч, правах доступа или в будущих версиях сервисов.

README по-прежнему описывает запуск Browser Connector как вторичного технического пути. Это описание реализации, а не отмена продуктового решения: для целевого сценария используется Discord, а browser-коннекторы оставлены для истории исследования и при необходимости повторных ручных проверок.

## Live-результат и локальные артефакты

### Один Discord live-прогон

Ниже приведены операторские показатели одного реального голосового прогона от 06.12.2026 (включая получение аудио и передачу в Deepgram); они не являются воспроизводимым автоматическим тестом. Операторская запись сообщает о двух пользователях в одной комнате. Локальный [discord-smoke-deepgram.jsonl](../out/discord-smoke-deepgram.jsonl) содержит два уникальных joined/left participant ID, но сам по себе не доказывает live-provenance этих записей.

| Метрика | Значение |
|---|---:|
| `frames_in` | 1 590 |
| `asr_opens` | 2 |
| `audio_ms_sent` | 50 434 ms |
| `gaps_filled` | 155 |
| Финальные транскрипции | 10 |
| `keepalives` | 2 |
| `gaps_restarted` | 1 |

Это предоставленные данные уже выполненного live-теста, а не тест, повторённый в ходе этой очистки. Утверждение о двух пользователях и эти метрики являются операторской записью, а не воспроизводимым автоматическим результатом; наличие двух уникальных `participant.id` в JSONL само по себе не доказывает происхождение данных от live-звонка. `gaps_filled` означает заполнение коротких временных пропусков тишиной, а не 155 подтверждённых потерь аудио. `gaps_restarted = 1` указывает на один длинный timestamp gap, после которого Hub пересоздал ASR stream.

### JSONL snapshot

`out/transcripts.jsonl` — локальный накопленный файл, а не run-scoped отчёт. На момент аудита: 49 733 bytes, 167 корректно разобранных JSONL records: 116 lifecycle и 51 transcript; все 51 transcript были финальными. Transcript records распределены как file — 19, MTS Link — 5, Discord — 27, Telemost — 0. Lifecycle records: file — 8, Telemost — 10, MTS Link — 55, Discord — 43.

Без текста транскрипций были проверены только валидность JSON, типы/счётчики записей и агрегированные lifecycle counters. Эти цифры отражают несколько локальных запусков и не совпадают с одной live-сессией: например, Discord snapshot содержит 27 финальных записей в совокупности, тогда как отдельный записанный live-прогон выше содержит 10. JSONL не доказывает, что браузерные дорожки соответствуют отдельным людям.

В каталоге `out/` обнаружены также отдельные локальные JSONL-логи Discord, MTS Link и Telemost. Их содержимое транскрипций не читалось. Реальные `.env`-файлы также не читались. Git tracking/ignore проверки подтвердили, что `.env`, `connectors/discord/.env` и `out/transcripts.jsonl` игнорируются, а в tracked tree присутствуют только `.env.example` шаблоны. Эти пользовательские локальные данные оставлены на месте.

## Автоматические проверки и границы доказательств

В ходе этого аудита:

- Python suite: `python -m unittest discover -s tests -v` — **61 тест passed** на Python 3.15.
- Полный Node suite: команда `node --test` для семи tracked test files — **50 тестов passed**, 0 failed.
- Discord package shortcut: `npm test --prefix connectors\discord` — **34 теста passed**, 0 failed; этот набор уже входит в полный Node suite.
- Python/JavaScript syntax checks, `git diff --check`, итоговый `git status` и `git diff --stat` выполнены отдельно; точные результаты — в завершении текущего аудита и истории проверки.

Python Hub tests используют локальный mock Deepgram, а connector tests — fake receiver/decoder/WebRTC/audio objects. Исключения: Supervisor suite включает небольшие настоящие дочерние Python процессы и отдельный Node.js вызов для проверки приоритета `HUB_URL`; это всё равно не проверка внешней Discord/Telemost/MTS Link встречи. Полный автоматически протестированный набор не подтверждает качество распознавания, раздельность браузерных аудиотреков или стабильность реального соединения.

Отдельный ранее записанный синтетический Chromium loopback с двумя сгенерированными аудиотреками измерил частоты 437 и 983 Hz при исходных 440 и 1000 Hz. Результат подтверждает только механику захвата синтетических треков через `AudioWorklet`, но не поведение Telemost или MTS Link; источник — `spikes/browser_capture_loopback.js`. Этот эксперимент в рамках очистки не повторялся.

## Запуск и повторяемые проверки

Команды Windows PowerShell запускаются из корня репозитория. Создание `.venv` рекомендуется, но не обязательно.

```powershell
# Установка Python-пакетов и тестовой extra
python -m pip install -e ".[test]"

# Node dependencies ставятся отдельно в каждом package root
Push-Location connectors; npm ci; Pop-Location
Push-Location connectors\browser; npm ci; npx playwright install chromium; Pop-Location
Push-Location connectors\discord; npm ci; Pop-Location

# Примеры Supervisor
python scripts\supervisor.py --discord
python scripts\supervisor.py --telemost-url "https://..."
python scripts\supervisor.py --mtslink-url "https://..."
python scripts\supervisor.py --discord --telemost-url "https://..." --mtslink-url "https://..." --policy always

# Тесты
python -m unittest discover -s tests -v
node --test connectors\common\resample.test.js connectors\common\hub_client.test.js connectors\browser\shutdown.test.js connectors\browser\mtslink\init.test.js connectors\browser\telemost\init.test.js connectors\discord\connect.test.js connectors\discord\bot.test.js

# Discord tests отдельно (подмножество полного набора)
npm test --prefix connectors\discord
```

Для MTS Link/Telemost рабочий пример — `--policy always`; без `--policy` default остаётся `on_speech`. Если пользователь запускает браузерные площадки, потребуется вручную войти в каждую встречу. Ctrl+C в Supervisor — основной путь завершения; Hub должен завершаться последним.

## Известные ограничения и незавершённое

- Нет интеграции с AIMEE core, Redis sink, HTTP API, dashboard или отдельного Session Manager.
- Browser participant identity основана на track ID; фактическое соответствие человеку и server-side mix не подтверждены.
- Browser Connector-пути сохранены для исследования и ручных проверок, но не входят в целевой сценарий после решения тимлида. Возможность и допустимость их дальнейшего использования требуют отдельной проверки на реальных встречах.
- Discord live-проверка подтверждает один сценарий, но не две независимые комнаты одновременно и не общую стабильность всех сетей/серверов.
- JSONL хранит текстовые транскрипции локально; политика хранения/удаления и интеграция с последующим потребителем остаются вне этого сервиса.
- Мок Deepgram и синтетические connector tests не проверяют качество/латентность настоящего ASR и платформенный capture.
- В верхнем комментарии `connectors/discord/connect.js` указано, что DAVE receive проверен в реальном голосовом вызове; это согласуется с записанным live-результатом. Автоматические тесты этого live-сценария не заменяют.

## Состав и границы репозитория

README содержит пользовательские команды, AGENTS.md — рабочие инструкции, этот файл — текущую карту архитектуры и доказательств. Удалены старые документы и runbooks, которые дублировали эти материалы или описывали уже исправленные реализации. Сохранены отдельные эксперименты в `spikes/`, поскольку они проверяют разные вещи и не являются заменой production connector-ов: loopback capture, WebRTC track probe, файловый Deepgram stream и ранний Discord receive probe. `tools/mock_deepgram.py` обслуживает проверки Hub; `spikes/mock_deepgram.py` — отдельный старый standalone probe, поэтому эти два мока не взаимозаменяемы.

Корневой `.env`, Discord `.env`, `out/` и локальные пользовательские данные не удалялись и не изменялись.


## История проверки browser-коннекторов

Browser Connector-пути ниже сохранены как результаты технического исследования. Они не меняют решение использовать Discord как целевой сценарий.

### Проверка входящих аудиопотоков Telemost

**Дата проверки: 08.12.2026.**

В реальной встрече с двумя активными говорящими проверено содержимое `chrome://webrtc-internals`. Для соответствующего WebRTC-соединения обнаружена одна входящая RTP-статистика с `kind=audio` и одна видеостатистика. Отдельные входящие RTP audio streams для каждого участника не обнаружены.

В некоторых запусках Browser Connector регистрировал более одного события `track`, однако наличие нескольких MediaStreamTrack само по себе не доказывает наличие отдельных аудиопотоков участников. Дополнительные треки могли завершаться без передачи содержательного аудио. Идентификатор `participant.id` в Browser Connector основан на ID трека и не является идентификатором пользователя Telemost.

Результат `webrtc-internals` показывает, что в проверенной сессии браузеру был предоставлен один входящий аудиопоток, содержащий речь нескольких участников. Индивидуальные RTP-потоки участников на стороне Browser Connector не наблюдались. Перехват `RTCPeerConnection.ontrack` не позволяет восстановить отдельные голоса, если они не передаются браузеру как отдельные потоки.

Наблюдение согласуется с опубликованным описанием медиапередачи Telemost: до 12 независимых видеопотоков участников и отдельный аудиопоток. Это не доказывает неизменность медиасхемы для всех режимов, встреч и конфигураций Telemost.

Deepgram Streaming diarization v1 была включена в тесте смешанного аудио, однако все проверенные слова получили `speaker 0`. Успешное разделение нескольких говорящих в этой сессии не подтверждено.

**Текущий вывод:** получение отдельных аудиодорожек участников Telemost через существующий Browser Connector в проверенной конфигурации не подтверждено. Возможные направления дальнейшего исследования — diarization смешанного аудиопотока и получение метаданных активного говорящего из интерфейса или доступного сигналинга.

### Проверка входящих аудиопотоков MTS Link

В тестировании MTS Link через реализованный Browser Connector также был получен смешанный входящий аудиопоток вместо отдельных дорожек участников. Сведения о числе треков, RTP-статистике, модели встречи и метриках этого прогона в материалах репозитория отсутствуют, поэтому они здесь не реконструируются.

**Текущий вывод:** в проверенной конфигурации отдельные дорожки участников MTS Link не были получены. Это не доказывает, что площадка принципиально не может предоставить такие дорожки при иных режимах или настройках. Для текущего продукта дальнейшая проработка остановлена: MTS Link исключён из целевого сценария решением тимлида.
