# AIMEE Listener

AIMEE Listener — отдельный Python Hub и набор коннекторов для передачи аудио групповых звонков в потоковое распознавание Deepgram. Hub принимает аудиокадры, ведёт отдельный поток обработки для каждой дорожки участника и сохраняет события транскрипции и жизненного цикла в JSONL и/или выводит финальные реплики в консоль. Проект не является частью `aimee-gateway` или `aimee-device`.

Основной воспроизводимый сценарий запуска — Windows 11 и PowerShell; основной сценарий использования — Discord. MTS Link и Яндекс Телемост подключаются вторым путём через Playwright в видимом окне Chromium и требуют ручного входа во встречу. Технический отчёт с архитектурой, проверенными результатами и ограничениями находится в [docs/TECHNICAL_REPORT.md](docs/TECHNICAL_REPORT.md).

## Возможности

- **Python Hub** принимает WebSocket-соединения от коннекторов, проверяет формат кадров, ведёт поток для каждого сочетания платформы, встречи и участника, применяет энергетический VAD и управляет соединениями ASR.
- **Deepgram ASR** получает PCM по отдельному WebSocket-соединению на поток участника. По умолчанию Hub открывает ASR-поток при обнаружении достаточно громкого аудио; также доступна политика `always`.
- **Discord Connector** (основной сценарий) подключается к выбранному командой `/join` голосовому каналу от имени Discord-бота, подписывается на аудио участников, декодирует Opus и передаёт звук в Hub; отключение выполняется через `/leave`.
- **Browser Connector** (исследовательский сценарий) для MTS Link и Яндекс Телемоста подключается через Playwright в **видимом окне Chromium (без headless-режима, `headless: false`)**. Пользователь сам входит во встречу, а коннектор передаёт входящие WebRTC-аудиодорожки в Hub. В проверенных конфигурациях обеих площадок получен смешанный входящий аудиопоток, а отдельные дорожки участников не наблюдались. Поэтому эти платформы исключены из целевого сценария; это не утверждение об отсутствии раздельных дорожек во всех их режимах и конфигурациях.
- Коннекторы отправляют **моно PCM signed 16-bit little-endian, 16 000 Гц** с временной меткой кадра и последовательным номером; точность временной метки зависит от коннектора.
- Если платформа отдаёт отдельные аудиодорожки, Hub обрабатывает их независимо. Для браузерных площадок участник пока определяется по ID аудиодорожки, а не по имени пользователя.
- Результаты записываются в JSONL (по умолчанию `out/transcripts.jsonl`) и финальные реплики выводятся в консоль. Аудио в файлы Hub не записывает.
- `connectors/file_replay.py` и `tools/mock_deepgram.py` — вспомогательные средства локальной проверки; mock возвращает условный текст и не проверяет качество распознавания.

## Архитектура

Коннекторы отвечают за подключение к платформе, извлечение и нормализацию аудио, а также за отправку аудиокадров и управляющих событий. Общий wire-протокол задаёт формат сообщений между коннектором и Hub. Hub восстанавливает временную шкалу, может заполнять короткие пропуски тишиной, управляет ASR-сессиями и передаёт результаты выходным sink-ам.

Основной поток данных (на примере Discord):

```text
Discord voice channel
  → Discord Connector (Opus decode → mono PCM 16 кГц)
  → Python Hub (wire-формат, временная шкала, lifecycle)
  → поток участника ParticipantStream (key: platform, room_id, participant.id)
  → VAD / ASR policy → Deepgram Streaming ASR (отдельный поток на участника)
  → Console + JSONL
```

Тот же путь у браузерных коннекторов (MTS Link / Яндекс Телемост), только вместо Discord Connector используется Playwright-коннектор, а вместо Opus decode — WebRTC аудиодорожка (AudioWorklet / ScriptProcessor).

```mermaid
flowchart LR
  M[MTS Link] --> BM[Browser Connector]
  T[Яндекс Телемост] --> BT[Browser Connector]
  D[Discord voice channel] --> DC[Discord Connector]
  BM -->|PCM + timestamps + lifecycle| H[Python Hub]
  BT -->|PCM + timestamps + lifecycle| H
  DC -->|PCM + timestamps + lifecycle| H
  H -->|поток участника| P[ParticipantStream]
  P -->|VAD / policy| DG[Deepgram Streaming ASR]
  DG -->|Results| H
  H --> C[Консоль]
  H --> J[JSONL]
```

Файлы контракта: [audio_frame.schema.json](contract/audio_frame.schema.json), [lifecycle.schema.json](contract/lifecycle.schema.json) и [transcript.schema.json](contract/transcript.schema.json). Это контракт данного проекта между коннекторами и Hub, а не контракт AIMEE core.

## Требования

| Компонент | Требование |
|---|---|
| Python | Python 3.11 или новее (`pyproject.toml`) |
| Python-пакеты | `websockets>=14,<16`, `python-dotenv>=1.0,<2`; устанавливаются через `pip install -e .` |
| Node.js | Node.js 22.12 или новее для полного набора коннекторов; Browser Connector использует Playwright, Discord `@discordjs/voice` требует Node 22.12+ |
| Node-пакеты | Общий клиент: `ws ^8.23.1`; Browser: `playwright ^1.65.2`; Discord: `@discordjs/voice 0.19.2`, `@snazzah/davey 0.2.0`, `discord.js 14.28.1`, `libsodium-wrappers ^0.7.15`, `opusscript 0.0.8`, `prism-media 1.3.5` (см. package manifests и lock-файлы) |
| Chromium | Устанавливается командой Playwright, приведённой ниже |
| Сеть и учётные данные | Для настоящего распознавания нужны доступ к Deepgram и `DEEPGRAM_API_KEY`; для платформ нужны доступ к соответствующей встрече/голосовому каналу и необходимые учётные данные |
| ffmpeg | Не требуется для MTS, Telemost или Discord. Нужен `file_replay` только для перекодирования WAV/аудио, которое не является PCM WAV mono/16 кГц/s16le |

## Установка

Клонируйте репозиторий или перейдите в уже существующий checkout:

```powershell
git clone https://github.com/yarovoy762dmij/aimee-listener.git
Set-Location aimee-listener
```

Виртуальное окружение рекомендуется, но не обязательно. Установите проект и Python-зависимости из корня репозитория:

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install -e .
```

Если окружение не создаётся, используйте установленный Python 3.11+ и команды `python -m pip ...`. Если политика PowerShell не разрешает активацию скрипта, не меняйте системную политику: вызывайте `.\.venv\Scripts\python.exe` напрямую.

Создайте корневой `.env` из шаблона, если его ещё нет, и заполните `DEEPGRAM_API_KEY`:

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
```

Все три каталога имеют собственные `package.json` и `package-lock.json`; `npm ci` запускайте отдельно в каждом каталоге. Последовательность ниже рассчитана на запуск из корня проекта в Windows PowerShell:

```powershell
Push-Location connectors
npm ci
Push-Location browser
npm ci
npx playwright install chromium
Pop-Location
Push-Location discord
npm ci
Pop-Location
Pop-Location
```

## Конфигурация

### Hub и Deepgram

При запуске `python -m hub` Hub загружает **корневой** `.env` через `python-dotenv` с `override=False`: уже заданные переменные процесса имеют приоритет. Значения можно также задать в окружении вручную. CLI-параметры Hub переопределяют соответствующие значения конфигурации.

| Переменная | Назначение | Значение по умолчанию | Обязательность | Где задаётся |
|---|---|---|---|---|
| `DEEPGRAM_API_KEY` | Ключ Deepgram | Не задан | Да для стандартного Deepgram endpoint; для локального совместимого mock не требуется | Корневой `.env`, шаблон [.env.example](.env.example) |
| `DEEPGRAM_URL` | WebSocket endpoint ASR | `wss://api.deepgram.com/v1/listen` | Нет | Корневой `.env` или окружение; в `.env.example` не указан |
| `DEEPGRAM_MODEL` | Модель Deepgram | `nova-3` | Нет | Корневой `.env`, `.env.example`; CLI `--model` |
| `DEEPGRAM_LANGUAGE` | Язык распознавания | `ru` | Нет | Корневой `.env`, `.env.example`; CLI `--language` |
| `DEEPGRAM_DIARIZE_MODEL` | Модель диаризации, если поддерживается аккаунтом/endpoint | Не задано | Нет | Корневой `.env` или окружение; CLI `--diarize-model` |
| `LISTENER_HOST` | Адрес, на котором Hub слушает коннекторы | `127.0.0.1` | Нет | Корневой `.env`, `.env.example`; CLI `--host` |
| `LISTENER_PORT` | Порт Hub | `8765` | Нет | Корневой `.env`, `.env.example`; CLI `--port` |
| `LISTENER_POLICY` | Политика открытия ASR: `on_speech` или `always` | `on_speech` | Нет | Корневой `.env`, `.env.example`; CLI `--policy` |
| `LISTENER_OUT` | Путь к JSONL-файлу событий | `out/transcripts.jsonl` | Нет | Корневой `.env`, `.env.example`; CLI `--out` |
| `LISTENER_INTERIM` | Включить запись промежуточных результатов | `false` | Нет | Корневой `.env` или окружение; CLI `--interim` включает их |

При `on_speech` Hub использует энергетический VAD: он реагирует на уровень сигнала, а не распознаёт речь как таковую. Перед открытием ASR-потока используется 500 мс preroll; после 25 секунд без обнаруженной речи поток закрывается. При `always` ASR-поток остаётся открытым, пока активен поток участника. Hub посылает KeepAlive в паузах.

CLI также поддерживает `--asr-url`, `--diarize-model`, `--interim`, `--quiet` и `-v`/`--verbose`. Например, `--out ""` отключает JSONL-файл, оставляя консольный вывод. Пустое значение `LISTENER_OUT` само по себе **не** отключает файл: пустые переменные конфигурации считаются не заданными.

### Discord Connector

Discord Connector загружает переменные из файла только когда запущен через `node --env-file=.env connect.js`. Путь `.env` разрешается относительно текущего каталога — запускайте команду из `connectors/discord`.

| Переменная | Назначение | Значение по умолчанию | Обязательность | Где задаётся |
|---|---|---|---|---|
| `DISCORD_TOKEN` | Токен Discord-бота | Не задан | Да | `connectors/discord/.env`, шаблон [connectors/discord/.env.example](connectors/discord/.env.example) |
| `DISCORD_CLIENT_ID` | ID Discord application для регистрации глобальных команд | Не задан | Да | `connectors/discord/.env`, `.env.example` |
| `HUB_URL` | WebSocket URL Hub (`ws://` или `wss://`) | `ws://127.0.0.1:8765` | Нет | `connectors/discord/.env`, `.env.example` |

### Browser Connector

Browser Connector не загружает `.env` сам. Переменные должны быть заданы в окружении запущенного процесса; параметры встречи передаются аргументами командной строки.

| Переменная / параметр | Назначение | Значение по умолчанию | Обязательность | Где задаётся |
|---|---|---|---|---|
| `HUB_URL` | WebSocket URL Hub | `ws://127.0.0.1:8765` | Нет | Окружение; либо CLI `--hub` |
| `PROBE_CHANNEL` | Канал установленного браузера Playwright, например `chrome` | Не задан; Playwright запускает свой Chromium | Нет | Окружение |
| `--platform` | Платформа: `telemost` или `mtslink` | Нет | Да | Аргумент `connect.js` |
| `--url` | Ссылка на встречу | Нет | Да | Аргумент `connect.js` |
| `--room` | Идентификатор комнаты в Hub | Часть URL без `http(s)://`, ограниченная 120 символами | Нет | Аргумент `connect.js` |
| `--hub` | WebSocket URL Hub | `HUB_URL` или `ws://127.0.0.1:8765` | Нет | Аргумент `connect.js` |

**Не коммитьте реальные ключи и токены**, не вставляйте их в команды, README, issues или чаты. Корневой `.env` и `connectors/discord/.env` предназначены только для локальных секретов; `.gitignore` исключает `.env`.

## Запуск Hub

Из корня проекта после установки Python-зависимостей (venv рекомендуется, но не обязателен):

```powershell
python -m hub
```

По умолчанию Hub слушает `127.0.0.1:8765`, использует политику ASR `on_speech`, модель Deepgram `nova-3`, язык `ru`, и пишет события в `out/transcripts.jsonl`. Каталог для файла создаётся автоматически; JSONL открывается в режиме добавления. Финальные реплики одновременно выводятся в консоль.

`on_speech` использует энергетический VAD: тихая речь может не пройти порог, а после 25 секунд без обнаруженной речи ASR-сессия закрывается. При `always` Hub открывает ASR-сессию при первом PCM-кадре и не закрывает её из-за тишины; соединение поддерживается KeepAlive до завершения потока участника. При разрыве аудио дольше `gap_fill_max_ms` (по умолчанию 3000 мс) Hub закрывает текущий ASR-поток и открывает новый при поступлении аудио. При временной ошибке ASR Hub пытается переподключиться автоматически.

Для рабочего сценария с MTS Link и Яндекс Телемост рекомендуется запускать Hub так:

```powershell
python -m hub --policy always
```

Это переопределяет политику только для данного запуска Hub. Глобальное значение по умолчанию остаётся `on_speech`.

Можно переопределить настройки аргументами, например:

```powershell
python -m hub --host 127.0.0.1 --port 8765 --policy always --out out/session.jsonl
```

Промежуточные результаты включаются флагом `--interim`; `--quiet` отключает печать событий в консоль, но не JSONL. Для штатного завершения нажмите **Ctrl+C**: Hub закрывает активные ASR-потоки и файл результата.

## Запуск Discord (основной сценарий)

Discord bot остаётся онлайн, но **не подключается к голосовому каналу автоматически**. После одноразовой регистрации глобальных slash-команд можно управлять отдельными голосовыми сессиями для разных серверов:

- `/join channel:<voice channel>` подключает bot к обычному голосовому каналу текущего сервера. Вызывающему нужны `Manage Channels`; bot нужны `View Channel` и `Connect`.
- `/leave` завершает только голосовую сессию текущего сервера и также требует `Manage Channels`.
- `/status` показывает состояние текущего сервера (`disconnected`, `connecting`, `connected` или `stopping`) и имя канала, если bot подключён. Команда доступна всем участникам сервера.

Каждый сервер имеет независимую сессию и Hub room. Повторный `/join` в том же канале не создаёт вторую сессию; выбор другого канала сначала завершает прежнюю сессию этого сервера. Другие серверы при этом не затрагиваются.

1. Создайте Discord application и bot. Приглашайте приложение на сервера со scopes `bot` и `applications.commands`; включите bot permissions `View Channel` и `Connect`. Для управления сессиями участнику нужны `Manage Channels`.
2. Скопируйте шаблон, если локального `.env` ещё нет, и заполните `DISCORD_TOKEN`, `DISCORD_CLIENT_ID` и `HUB_URL`:

   ```powershell
   Set-Location connectors\discord
   if (-not (Test-Path .env)) { Copy-Item .env.example .env }
   ```

3. Один раз зарегистрируйте глобальные slash-команды:

   ```powershell
   npm run deploy-commands
   ```

4. Для ручного запуска откройте PowerShell в корне проекта и запустите Hub: `python -m hub`.

5. Запустите bot из `connectors/discord`:

   ```powershell
   npm start
   ```

6. В Discord выполните `/join channel:<голосовой канал>`, говорите в канале и проверяйте финальные реплики в консоли Hub и события в `out/transcripts.jsonl`. Завершение — `/leave` для голосовой сессии текущего сервера.

Эта последовательность относится к ручному запуску. Если используется `python scripts\supervisor.py --discord`, Supervisor сам запускает и Hub, и Discord Connector; отдельно выполнять `npm start` не нужно.

Команды регистрируются отдельно и не разворачиваются при каждом запуске bot. Gateway intents: `Guilds` и `GuildVoiceStates`. После `/join` bot подключается с выключенным собственным микрофоном (`selfMute: true`), но с включённым приёмом голоса (`selfDeaf: false`), и использует DAVE encryption. Приём Discord audio через DAVE успешно проверен в реальном голосовом вызове; автоматические тесты отдельно используют mock-соединения и синтетические аудиопотоки.

## Запуск MTS Link и Telemost (вторичный сценарий)

Этот путь сохранён для исследования: он требует Playwright с видимым окном Chromium (без headless-режима) и ручного входа во встречу. В проверенных конфигурациях MTS Link и Телемоста был получен смешанный входящий аудиопоток, без отдельных дорожек участников. Поэтому эти коннекторы не используются в целевом сценарии; наблюдение не распространяется на все возможные режимы и конфигурации платформ.

Убедитесь, что Hub уже запущен. В отдельном PowerShell из каталога `connectors/browser`:

```powershell
Set-Location connectors\browser
node connect.js --platform telemost --url "https://telemost.yandex.ru/ссылка-на-встречу"
```

Для MTS Link:

```powershell
node connect.js --platform mtslink --url "https://ссылка-на-встречу"
```

Поддерживаются только значения `telemost` и `mtslink`. Для другого Hub или идентификатора комнаты доступны `--hub ws://127.0.0.1:8765` и `--room <id>`. После запуска откроется **видимое окно Chromium**; **войдите во встречу вручную** — гостем или своей учётной записью, если это требует площадка. Коннектор не нажимает кнопки входа и не использует микрофон бота; разрешение/настройку микрофона при входе следует оставить выключенной.

Когда страница создаёт входящие WebRTC audio tracks, коннектор передаёт каждую дорожку в Hub как отдельного участника. В браузерном connector ID и имя участника формируются на основе ID дорожки (`track:<id>`), а не идентичности пользователя платформы. Если площадка отдаёт общий микс одной дорожкой, разделить говорящих на стороне Listener нельзя.

Пути инициализации отличаются:

- **Telemost** использует встроенный в `connect.js` INIT с `AudioWorklet`. Он не передаёт явный timestamp, поэтому `HubClient.sendPcm()` ставит `Date.now()` в момент отправки блока.
- **MTS Link** выбирает отдельный модуль [connectors/browser/mtslink/init.js](connectors/browser/mtslink/init.js): `AudioContext` 48 кГц, `ScriptProcessorNode` с буфером 4096, zero-gain audio graph, преобразование в mono PCM16 16 кГц и отправка блоками по 320 сэмплов. Для каждой дорожки timestamp рассчитывается по числу обработанных PCM-сэмплов от начального значения `Date.now()`, зафиксированного при настройке графа до `AudioContext.resume()`. Это непрерывная расчётная шкала, а не аппаратно измеренное время захвата.

Аудио и служебные события идут в Hub по WebSocket, затем аудио направляется в Deepgram. Для завершения остановите connector через **Ctrl+C**; при штатном завершении browser connector отправляет Hub событие окончания комнаты. Точность метки Discord описана в разделе «Формат аудио и протокол».

## Единый запуск через Supervisor

Для совместного запуска Hub и выбранных коннекторов из корня проекта используйте `scripts\supervisor.py`. Корневой `.env` загружается тем же механизмом, что и при `python -m hub`; перед запуском добавьте туда `DEEPGRAM_API_KEY`. Для Discord отдельно настройте `connectors\discord\.env` (`DISCORD_TOKEN`, `DISCORD_CLIENT_ID`). Если шаблонные файлы ещё не скопированы:

```powershell
if (-not (Test-Path .env)) { Copy-Item .env.example .env }
if (-not (Test-Path connectors\discord\.env)) { Copy-Item connectors\discord\.env.example connectors\discord\.env }
```

Supervisor передаёт всем коннекторам `HUB_URL`, рассчитанный из эффективных `--host` и `--port`; это значение окружения имеет приоритет над `HUB_URL` в Discord `.env`.

Python-пакеты и Node-зависимости устанавливаются вручную, автоматически Supervisor ничего не устанавливает:

```powershell
python -m pip install -e .
Push-Location connectors
npm ci
Pop-Location
Push-Location connectors\discord
npm ci
Pop-Location
Push-Location connectors\browser
npm ci
npx playwright install chromium
Pop-Location
```

Запускайте только нужные источники; их можно сочетать:

```powershell
# Только Discord
python scripts\supervisor.py --discord

# Только Telemost или MTS Link
python scripts\supervisor.py --telemost-url "https://telemost.yandex.ru/ссылка-на-встречу"
python scripts\supervisor.py --mtslink-url "https://ссылка-на-встречу"

# Все источники
python scripts\supervisor.py --discord --telemost-url "https://telemost.yandex.ru/ссылка-на-встречу" --mtslink-url "https://ссылка-на-встречу"

# Параметры Hub; если не указаны, берутся из корневого .env или Config по умолчанию
python scripts\supervisor.py --discord --host 127.0.0.1 --port 8765 --policy always
```

Если не выбран ни один коннектор, Supervisor завершится с ошибкой и не запустит Hub. Он сначала проверяет зависимости и доступность порта, запускает один Hub и дожидается его TCP-ready состояния, затем запускает выбранные коннекторы. Для `--host 0.0.0.0` коннекторы используют `127.0.0.1`, а для `--host ::` — `::1`. При `--policy always` для браузерных источников выводится предупреждение о возможном расходе Deepgram на пустых аудиотреках.

Для Browser Connector откроется отдельное окно Chromium на каждую выбранную платформу; во встречу нужно войти вручную. Закрытие окна завершает соответствующий Worker, который не перезапускается; остальные коннекторы продолжают работу. Когда завершатся все коннекторы, Supervisor остановит Hub.

Нажмите **Ctrl+C** в окне Supervisor для штатной остановки. Supervisor однократно отправляет `shutdown` коннекторам через stdin, ждёт их завершения и только затем отправляет `shutdown` Hub. Повторный Ctrl+C не запускает параллельную очистку. Если процесс не завершился в отведённое время, Supervisor сообщает об ошибке и использует `taskkill /T /F` как аварийный fallback. При неожиданном завершении Hub оставшиеся коннекторы также получают штатную команду завершения.

### Ручная проверка в Windows 11

Выполняйте команды из корня проекта. При использовании `.venv` активируйте его либо вызывайте `.\.venv\Scripts\python.exe` напрямую. Браузерные проверки требуют отдельной настоящей встречи и ручного входа; автоматические тесты их не заменяют.

```powershell
# A. Discord отдельно
python scripts\supervisor.py --discord

# B. Telemost отдельно
python scripts\supervisor.py --telemost-url "https://telemost.yandex.ru/ссылка-на-встречу"

# C. Discord + Telemost
python scripts\supervisor.py --discord --telemost-url "https://telemost.yandex.ru/ссылка-на-встречу"

# D. Telemost + MTS Link
python scripts\supervisor.py --telemost-url "https://telemost.yandex.ru/ссылка-на-встречу" --mtslink-url "https://ссылка-на-встречу"
```

Для **E. Аварийное закрытие Browser Worker** запустите сценарий D, затем закройте одно окно Chromium. Убедитесь, что этот Worker не перезапустился, а оставшийся коннектор продолжает работу; закройте второе окно и проверьте остановку Hub после последнего коннектора.

Для **F. Занятого порта Hub** в первом PowerShell запустите временный TCP listener:

```powershell
python -c "import socket; s=socket.socket(); s.bind(('127.0.0.1',8765)); s.listen(1); print('port is occupied'); input(); s.close()"
```

Во втором PowerShell из корня запустите `python scripts\supervisor.py --discord --port 8765`. Supervisor должен вывести ошибку с host/port и не запускать второй Hub. Остановите временный listener через Ctrl+C.

## Формат аудио и протокол

Hub принимает бинарные WebSocket-сообщения следующего вида:

```text
uint32 big-endian: длина JSON-заголовка
JSON UTF-8:        заголовок кадра
байты далее:       PCM payload
```

Заголовок включает `v: 1`, `platform`, `room_id`, `participant`, `t_capture_ms`, `seq` и объект `audio`. Валидируемый формат аудио: `pcm_s16le`, 16 000 Гц, один канал; длина payload должна быть равна `audio.samples * 2`. Типичный кадр коннекторов — 320 сэмплов, 640 байт, то есть 20 мс.

`t_capture_ms` — поле Unix-времени в миллисекундах, предназначенное для обозначения начала аудиокадра; Hub использует его для временного порядка и определения разрывов. Фактический способ назначения зависит от коннектора: MTS вычисляет непрерывную шкалу по обработанным PCM-сэмплам от начального `Date.now()`; Telemost получает `Date.now()` в `HubClient.sendPcm()` при отправке; Discord передаёт оценку, основанную на времени отправки пачки и 20-мс шагах кадров. Поэтому поле не во всех коннекторах является точно измеренным временем захвата. `seq` — возрастающий номер аудиокадра внутри ID участника.

Управляющие WebSocket-сообщения передаются JSON-текстом. Коннекторы используют `participant_joined`, `participant_left`, `room_ended` и `status`; Hub формирует события жизненного цикла, включая `asr_opened`, `asr_closed`, `asr_reconnecting` и `asr_unavailable`. Ошибки формата возвращаются коннектору как `error`; подтверждение `ack` выдаётся для `participant_left` и `room_ended`.

## Результаты

По умолчанию Hub добавляет события в `out/transcripts.jsonl` (один JSON-объект на строку) и печатает финальные транскрипции в консоль. В этом же файле хранятся события жизненного цикла. Путь задаётся `LISTENER_OUT` или CLI `--out`; `--out ""` отключает файл.

Пример записи транскрипции, сформированной Hub:

```json
{"v":1,"type":"transcript","platform":"mtslink","room_id":"meeting-123","participant":{"id":"track:abc123","name":"дорожка abc123","id_source":"track_index"},"text":"Добрый день.","is_final":true,"speech_final":true,"start_ms":1796670000000,"end_ms":1796670001200,"confidence":0.97,"source":"deepgram","stream_id":"s1"}
```

`start_ms` и `end_ms` — абсолютное Unix-время в миллисекундах. При включённой диаризации Deepgram событие может также включать `words`, `segments`, `diarize_info` или `diarize_warning`.

## Тестирование

Установите Python-зависимость для тестов из корня проекта:

```powershell
python -m pip install -e ".[test]"
```

Запускайте Python- и полные Node.js-тесты из корня проекта:

```powershell
python -m unittest discover -s tests -v
node --test connectors\common\resample.test.js connectors\common\hub_client.test.js connectors\browser\shutdown.test.js connectors\browser\mtslink\init.test.js connectors\browser\telemost\init.test.js connectors\discord\connect.test.js connectors\discord\bot.test.js
npm test --prefix connectors\discord
```

- Python `unittest` проверяет Hub, протокол, VAD, policies/таймауты ASR, переподключение, JSONL, обработку результатов и совместимость кадра Node → Python. Большинство сетевых сценариев используют локальный mock Deepgram.
- Node `--test` запускает тесты общего HubClient/wire-кода, Browser shutdown и аудиозахвата, Discord receiver и slash-command lifecycle. `npm test --prefix connectors\discord` отдельно повторяет набор Discord-тестов.
- Корневой `connectors/package.json` содержит placeholder script, который намеренно завершается ошибкой; для полного Node-набора используйте перечисленную команду `node --test`.
- `mtslink/init.test.js` запускает MTS INIT в тестовом VM с поддельными WebRTC/AudioContext объектами. Проверяются буферный остаток, непрерывность и независимость timestamp дорожек, а также поведение HubClient при явном и автоматическом timestamp. Это **синтетический тест**, не подключение к настоящей встрече.
- `connect.test.js` проверяет жизненный цикл Discord-подписок и обработку PCM на поддельных receiver/decoder-потоках. Он **не** подключается к Discord.

Для проверки синтаксиса всех отслеживаемых JavaScript-файлов и компиляции всех отслеживаемых Python-файлов используйте из корня:

```powershell
$jsFiles = git ls-files | Where-Object { $_ -like '*.js' }
foreach ($file in $jsFiles) { node --check $file; if ($LASTEXITCODE -ne 0) { throw "node --check failed: $file" } }
$pyFiles = git ls-files | Where-Object { $_ -like '*.py' }
foreach ($file in $pyFiles) { python -m py_compile $file; if ($LASTEXITCODE -ne 0) { throw "py_compile failed: $file" } }
git diff --check
```

Для проверки локального JSONL без вывода текста транскрипций:

```powershell
python -c "import json; from pathlib import Path; p=Path('out/transcripts.jsonl'); rows=[json.loads(line) for line in p.open(encoding='utf-8')]; print(f'{len(rows)} valid JSONL records')"
```

Файл `out/transcripts.jsonl` содержит текст транскрипций и lifecycle-события. Он предназначен для локального использования и исключён из Git; перед передачей файла проверьте его содержимое и разрешение участников на обработку речи.

## Типовой сценарий запуска

1. Установите зависимости, добавьте `DEEPGRAM_API_KEY` в корневой `.env`, а для Discord настройте `connectors\discord\.env` (`DISCORD_TOKEN`, `DISCORD_CLIENT_ID`). Один раз выполните `npm run deploy-commands` из `connectors\discord`.
2. Выберите **один** способ запуска.

   **Ручной запуск:**

   1. В корне проекта запустите Hub: `python -m hub`.
   2. В отдельном PowerShell перейдите в `connectors\discord` и запустите bot: `npm start`.
   3. В Discord выполните `/join channel:<голосовой канал>`.

   **Запуск через Supervisor:**

   1. В корне проекта выполните `python scripts\supervisor.py --discord`.
   2. В Discord выполните `/join channel:<голосовой канал>`.
   3. Не запускайте `npm start` отдельно: Discord Connector уже запущен Supervisor.

3. Говорите в канале и проверяйте финальные реплики в консоли Hub и события в `out/transcripts.jsonl`.
4. Завершите голосовую сессию командой `/leave`. При ручном запуске остановите bot и Hub через **Ctrl+C**; при запуске через Supervisor нажмите **Ctrl+C** один раз в его окне — он завершит коннектор, затем Hub.
5. Browser Connector для MTS Link и Телемоста сохранён только для исследования. При необходимости его можно запустить через `python scripts\supervisor.py --telemost-url ...` / `--mtslink-url ...` с `--policy always`; в открытом окне Chromium нужно вручную войти во встречу.

## Ограничения текущей реализации

- Supervisor объединяет запуск и штатную остановку Hub и выбранных коннекторов, но не является Web UI или отдельным Session Manager.
- В каждой Discord guild одновременно поддерживается одна активная голосовая сессия; канал выбирается через `/join`, отключение выполняется через `/leave`. Создание/приглашение Discord-бота выполняется вне Listener.
- Browser Connector требует ручного входа в страницу встречи. В проведённых тестах MTS Link и Телемоста наблюдался смешанный входящий аудиопоток, поэтому коннекторы не входят в целевой сценарий. ID браузерных участников основаны на WebRTC track ID; корректная привязка дорожки к имени человека не предоставляется, если её не отдаёт сам connector (сейчас browser connector использует только track ID).
- Browser Connector может обработать только реально полученные входящие WebRTC-аудиодорожки; если платформа отдаёт общий микс или не создаёт аудиотрек, Listener не может самостоятельно разделить/восстановить участников.
- MTS использует `ScriptProcessorNode` и обработку mono; автоматические тесты проверяют её на синтетических объектах, а не заменяют проверку в реальной встрече. Telemost и MTS имеют разные init-пути.
- Реальный приём звука Discord через DAVE уже проверен в голосовом вызове; стабильность соединения по-прежнему зависит от сети и Discord voice gateway.
- VAD — энергетический порог, а не модель определения речи. При шуме он может открывать ASR-поток на неречевых звуках.
- Hub связывает транскрипцию с участником/аудиодорожкой коннектора; в браузерных коннекторах это не гарантирует установление личности человека.

## Структура проекта

| Путь | Назначение |
|---|---|
| `hub/__main__.py` | Точка входа `python -m hub`: CLI, загрузка `.env`, конфигурация запуска, обработка сигналов и graceful shutdown |
| `hub/server.py` | Реализация класса `Hub`: WebSocket сервер и lifecycle потоков |
| `hub/config.py` | Конфигурация Hub и её валидация |
| `hub/sinks.py` | Вывод событий в консоль и append-only JSONL |
| `hub/session.py`, `hub/vad.py`, `hub/wire.py` | Потоки участников, VAD и проверка аудиокадров |
| `hub/asr/` | Интерфейс ASR и потоковая реализация Deepgram |
| `connectors/common/` | Общий HubClient, wire-формат и обработка PCM |
| `connectors/browser/` | Playwright connector для Telemost и MTS Link |
| `connectors/browser/mtslink/` | Отдельный MTS init и синтетические тесты |
| `connectors/discord/` | Discord voice connector и его тесты |
| `connectors/file_replay.py` | Передача аудиодорожек из файлов в Hub для локальной проверки |
| `contract/` | JSON Schema для аудиокадров, событий жизненного цикла и транскрипций |
| `tools/mock_deepgram.py` | Локальный mock Deepgram; генерирует условный текст, не распознаёт речь |
| `tests/` | Python unit- и локальные Hub/ASR-протокольные тесты |
| `scripts/supervisor.py` | Единый запуск Hub и выбранных коннекторов с согласованным shutdown |
| `docs/TECHNICAL_REPORT.md` | Актуальная архитектура, подтверждённые проверки и ограничения |
| `spikes/` | Экспериментальные материалы; не являются обязательной частью текущего сценария запуска |
