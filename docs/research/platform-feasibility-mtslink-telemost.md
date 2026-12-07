# Целесообразность подключения к MTS Link и Yandex Telemost (NW-59)

Режим: исследование, анализ исходников, архитектурное предложение. Код не менялся.
Источник правды: исходники репозитория `aimee-listener` (`connectors/browser/connect.js`, `connectors/common/`, `docs/research/mts-link-telemost-browser-auth.md`, `docs/solo-runbook.md`).
Не открывались и не читались реальные `.env`-файлы с секретами, браузерные профили и cookies.

## Общее

Целевой сценарий: пользователь передаёт ссылку на существующую встречу, Listener самостоятельно пытается подключиться к встрече через доступный браузерный механизм и шлёт аудио в Hub.

Базовый механизм capture реализован в `connectors/browser/connect.js`:
- Playwright запускает Chromium (`headless: false`, `channel` из `PROBE_CHANNEL`).
- `page.addInitScript(INIT)` подменяет `window.RTCPeerConnection` до загрузки страницы встречи.
- При событии `track` (только `kind === "audio"`) создаётся `AudioContext` на **48000 Гц** + `AudioWorkletNode` с кастомным процессором, который делает грубую 3:1 децимацию (усреднение каждых 3 сэмплов) и шлёт сэмплы через `window.__onPcm` в Node.
- Каждый трек регистрируется как отдельный участник с `id: track:<trackId>`, `id_source: "track_index"`, имя — часть ID трека.
- PCM отправляется в Hub через `HubClient.sendPcm` (кадр: uint32 BE длина JSON + JSON + PCM s16le 16 кГц моно).
- Вход во встречу происходит вручную: пользователь заходит в открытом окне браузера.
- Микрофон бота: «Блокировать».

**Критическое обнаружение в коде:** в строке `connectors/browser/connect.js:40` процессор содержит `const c=i[0]&&i[0][0];`. Здесь `i[0]` — канал (`Float32Array`), а `i[0][0]` — **один сэмпл (число)**. Из-за этого `c` становится числом, `c.length` — `undefined`, цикл децимации никогда не выполняется, и **PCM в Hub не уходит**. Это дефект кода; пока он не устранен, шаг проверки PCM в Hub будет отрицательным независимо от платформы.

Файлы:
- `connectors/browser/connect.js` — основной скрипт коннектора (строки 1–115).
- `connectors/common/hub_client.js` — клиент Hub (WebSocket, отправка кадров и событий).
- `connectors/common/wire.js` — формат кадра (совпадает с `hub/wire.py`).

---

## 1. Yandex Telemost

### 1.1. Текущая реализация browser connector

- Запуск: `node connect.js --platform telemost --url https://telemost.yandex.ru/j/...` (`connectors/browser/connect.js:20–26`).
- `room_id` вычисляется из URL (`connectors/browser/connect.js:27`): `url.replace(/^https?:\/\//, "").slice(0, 120)`.
- Платформа жёстко `"telemost"` (`connectors/browser/connect.js:23`).
- Перехват `RTCPeerConnection` через `INIT` (`connectors/browser/connect.js:29–59`).
- `AudioContext` на 48000 Гц, `AudioWorkletNode` с кастомным процессором (грубая 3:1 децимация до 16 кГц), отправка в Hub через `window.__onPcm` (`connectors/browser/connect.js:38–52, 88–95`).
- **Дефект:** `connectors/browser/connect.js:40` — `c=i[0]&&i[0][0]` делает `c` числом, цикл децимации не выполняется, PCM в Hub не уходит.

### 1.2. Вход гостем и вход в аккаунт

**Подтверждено исходниками / документацией:**
- Вход по ссылке встречи возможен; гость может входить без регистрации, но организатор может настроить зал ожидания (`docs/research/mts-link-telemost-browser-auth.md:87`, `docs/solo-runbook.md:2.2`).
- При первом входе браузер запрашивает доступ к микрофону и камере (`docs/solo-runbook.md:2.2`).
- Официальное API управляет только встречами (создать, прочитать, изменить), доступа к аудио и видео в реальном времени нет (`docs/solo-runbook.md:2.2`).
- Поля встречи: `join_url`, `waiting_room_level` (`PUBLIC`, `ORGANIZATION`, `ADMINS`), `sip_uri_meeting` и т.д. (`docs/solo-runbook.md:2.2`).

**Гипотезы (не проверены):**
- Вход гостем может требовать подтверждения организатором если стоит зал ожидания.
- Вход в аккаунт Яндекса может давать больше прав (соорганизатор, запись), но не даёт доступа к отдельным аудиопотокам через браузер.

### 1.3. Persistent browser profile

**Текущее состояние:** каждый запуск — новый чистый браузер без профиля (`chromium.launch` + `browser.newContext()`, `connectors/browser/connect.js:67–73`). Cookies / localStorage не сохраняются между запусками.

**Предложение (документ `docs/research/mts-link-telemost-browser-auth.md` §2.1, не реализовано):**
- Этап 0 — первоначальная настройка: `launchPersistentContext` или `storageState`, ручной вход, сохранение сессии.
- Этап 1 — повторный запуск с тем же профилем, проверка авторизации, открытие ссылки.
- Отдельные профили для каждой платформы: `profiles/telemost/`, профили вне репозитория (`.gitignore`).

### 1.4. Автоматическое присоединение к существующей встрече

- Коннектор открывает `page.goto(url)` без проверки состояния (`connectors/browser/connect.js:98`). Неизвестно, попал бот на страницу входа, в зал ожидания или сразу в встречу.
- Экран предварительного подключения (настройка камеры/микрофона, кнопка «Присоединиться») не обрабатывается автоматически — вход вручную.
- Зал ожидания: если требуется подтверждение организатором, бот остаётся в зале до ручного admit.

### 1.5. Ограничения ожидания допуска (waiting room)

- Если организатор настроил `waiting_room_level` не `PUBLIC`, гостя может не пустить без подтверждения (`docs/solo-runbook.md:2.2`).
- Организатор может запретить подключение (`docs/research/mts-link-telemost-browser-auth.md:5`).
- CAPTCHA / MFA не обрабатываются — коннектор останавливается с ошибкой (`docs/research/mts-link-telemost-browser-auth.md:6`).

### 1.6. Работа RTCPeerConnection

- Подменяется через `addInitScript` до запуска кода встречи (`connectors/browser/connect.js:30–57`).
- Событие `track` ловится для каждого входящего трека (`connectors/browser/connect.js:35`).
- Количество `RTCPeerConnection` и треков не зафиксировано в коде — требует реальной проверки через `chrome://webrtc-internals`.

### 1.7. Получение отдельных аудиотреков

**Не подтверждено.** Документ `docs/solo-runbook.md:2.2` и `docs/research/mts-link-telemost-browser-auth.md:88` указывают, что неизвестно, отдаёт ли сервер отдельные аудиотреки на участника или один смешанный. Требуется проверка через `chrome://webrtc-internals` и скрипт `spikes/probe_webrtc_tracks.js`.

Если сервер микширует всех в один трек — в Hub будет один «участник» (`track:<id>`), раздельный звук не получить.

### 1.8. Определение участника по треку

**Не подтверждено.** Текущая реализация использует `id_source: "track_index"`, имя — часть ID трека (`connectors/browser/connect.js:76–84`). Привязка к имени из интерфейса платформы отсутствует.

Возможные способы (гипотезы): SSRC, stream ID, порядок появления треков, совпадение по времени речи с активным говорящим в UI — не реализованы.

### 1.9. Получение PCM и передача в Hub

- `AudioContext` создаётся на **48000 Гц** (`connectors/browser/connect.js:38`).
- `AudioWorkletNode` с кастомным процессором получает `Float32Array` на 48 кГц и делает грубую 3:1 децимацию (усреднение каждых 3 сэмплов → 16 кГц), накапливая 320 сэмплов (20 мс при 16 кГц) и converte в `Int16Array(320)` (`connectors/browser/connect.js:39–52`).
- `__onPcm(trackId, samples)` создаёт `Buffer.alloc(samples.length * 2)` — 640 байт как `Int16LE` (`connectors/browser/connect.js:89–90`).
- `hub.sendPcm(participant, pcm)` посылает кадр с заголовком `audio: { encoding: "pcm_s16le", rate: 16000, channels: 1, samples: 320 }` (`connectors/common/hub_client.js:52–64`, `connectors/common/wire.js:9–19`).
- Hub валидирует: `pcm_s16le, 16000 Гц, моно` (`hub/wire.py:63`).
- **Дефект кода:** в строке `connectors/browser/connect.js:40` `c=i[0]&&i[0][0]` присваивает `c` одно число (первый сэмпл канала), а не массив канала. Из-за этого `c.length` — `undefined`, цикл децимации никогда не выполняется, `port.postMessage` не вызывается, и **PCM в Hub не уходит**.

### 1.10. Ограничения headless и Playwright

- Текущий режим: `headless: false` (`connectors/browser/connect.js:67`). Для серверного запуска нужен `headless: true` с `--autoplay-policy=no-user-gesture-required` и Xvfb или аналогичным (`docs/research/mts-link-telemost-browser-auth.md:103`).
- `PROBE_CHANNEL=chrome` если встроенный Chromium не пускает (`connectors/browser/connect.js:69`, `README.md:89`).
- Защита от автоматизации / капча при входе через headless — не проверялась (`docs/research/mts-link-telemost-browser-auth.md:89`).
- Браузерный коннектор ресурсоёмок (одному боту требуется полный Chromium) (`docs/research/mts-link-telemost-browser-auth.md:101`).

---

## 2. MTS Link

### 2.1. Текущая реализация browser connector

- Запуск: `node connect.js --platform mtslink --url https://...` (`connectors/browser/connect.js:20–26`).
- `room_id` вычисляется из URL (`connectors/browser/connect.js:27`).
- Платформа жёстко `"mtslink"` (`connectors/browser/connect.js:23`).
- Перехват `RTCPeerConnection` и отправка PCM в Hub — тот же код, что для Telemost (`connectors/browser/connect.js:29–95`).

### 2.2. Вход гостем и вход в аккаунт

**Не подтверждено.** Публичной документации по доступу к звуку встречи или подключению бота не найдено (`docs/solo-runbook.md:2.3`). Неизвестно, можно ли зайти гостем без регистрации и не нужен ли пароль / предварительная регистрация (`docs/research/mts-link-telemost-browser-auth.md:95`).

### 2.3. Persistent browser profile

То же, что для Telemost: текущий код не использует постоянный профиль (`connectors/browser/connect.js:67–73`). Предложение — `launchPersistentContext` с отдельным профилем `profiles/mtslink/` (не реализовано).

### 2.4. Автоматическое присоединение к существующей встрече

То же ограничение, что для Telemost: `page.goto(url)` без проверки состояния, вход вручную, экран предварительного подключения не обрабатывается.

### 2.5. Ограничения ожидания допуска

Неизвестно. Могут требоваться регистрация, пароль, подтверждение организатором, CAPTCHA. Не проверялось.

### 2.6. Работа RTCPeerConnection

Тот же механизм подмены через `addInitScript`, что для Telemost. Количество соединений и треков не зафиксировано.

### 2.7. Получение отдельных аудиотреков

**Не подтверждено.** Неизвестно, отдаёт ли MTS Link отдельные аудиотреки или общий микс. Требуется реальная проверка.

### 2.8. Определение участника по треку

**Не подтверждено.** Тот же подход `track:<id>`, без привязки к имени.

### 2.9. Получение PCM и передача в Hub

Тот же путь через `AudioWorklet` и `HubClient.sendPcm`, что для Telemost. См. раздел 1.9 за деталями, включая дефект `c=i[0]&&i[0][0]` в `connectors/browser/connect.js:40`.

### 2.10. Ограничения headless и Playwright

То же, что для Telemost. Дополнительно: неизвестно, пускает ли MTS Link автоматизированный браузер (защита от автоматизации).

---

## 3. Сравнительная сводка

| Аспект | Yandex Telemost | MTS Link |
|---|---|---|
| Текущая реализация browser connector | `connectors/browser/connect.js` (platform=telemost) | `connectors/browser/connect.js` (platform=mtslink) |
| Вход по ссылке встречи | Да, возможно гостем | Неизвестно |
| Вход в аккаунт | Возможен (Яндекс), OAuth | Неизвестно |
| Зал ожидания | `waiting_room_level` настраивается организатором | Неизвестно |
| Persistent профиль | Не реализован (предложение в `mts-link-telemost-browser-auth.md`) | Не реализован |
| Автоматическое присоединение | Нет (вход вручную) | Нет (вход вручную) |
| RTCPeerConnection перехват | Да, через `addInitScript` | Да, через `addInitScript` |
| Отдельные аудиотреки | Не подтверждено | Не подтверждено |
| Определение участника по треку | `track:<id>`, без имени | `track:<id>`, без имени |
| PCM → Hub | Через `AudioWorklet` + `HubClient.sendPcm` | Через `AudioWorklet` + `HubClient.sendPcm` |
| Headless / Playwright | `headless: false`, защита не проверена | `headless: false`, защита не проверена |

---

## 4. Что подтверждено исходниками, а что гипотеза

**Подтверждено исходниками:**
- Существует `connectors/browser/connect.js` с перехватом `RTCPeerConnection`, `AudioWorklet`, отправкой в Hub.
- Платформы `"telemost"` и `"mtslink"` поддерживаются на уровне CLI аргументов.
- Заголовок кадра в `HubClient.sendPcm` declares `audio: { encoding: "pcm_s16le", rate: 16000, channels: 1, samples }` (`connectors/common/wire.js:9–19`).
- Вход происходит вручную; микрофон бота блокируется.
- Нет постоянного профиля браузера между запусками.
- **Дефект кода:** в `connectors/browser/connect.js:40` `c=i[0]&&i[0][0]` присваивает одно число вместо массива канала; цикл децимации никогда не выполняется, PCM в Hub не уходит.

**Гипотезы (не проверены кодом, требуют реального тестирования):**
- Платформы отдают отдельные аудиотреки на участника.
- Гостя пускают без регистрации.
- Headless Chromium не блокируется защитой от автоматизации.
- Привязка трека к имени участника возможна через SSRC / время речи / UI.
- После устранения дефекта процессора PCM будет поступать в Hub в формате `pcm_s16le, 16 кГц, моно`.

**Результаты реального тестирования:** отсутствуют. Оба коннектора не проходили live-тест (`README.md:17`).

**Скрипт `spikes/probe_webrtc_tracks.js`:** существует (90 строк). Он перехватывает `RTCPeerConnection`, записывает события треков (`track.id`, `mid`, `streams`) и делает `pc.getStats()` для сбора `ssrc`, `packetsReceived`, `audioLevel` и т.д. каждые 2 секунды. Он **не шлёт PCM в Hub** и не подключается к Deepgram. Подходит только для этапа исследования аудиотреков (подсчёт треков, SSRC, уровни), но не для валидации доставки PCM в Hub. Не предлагать его как инструмент подтверждения PCM-пути.

---

## 5. Вывод

Для обеих платформ базовый механизм capture реализован, но есть две критические неизвестные переменные:

1. **Дефект кода:** в `connectors/browser/connect.js:40` `c=i[0]&&i[0][0]` делает `c` числом вместо массива канала; цикл децимации никогда не выполняется, и **PCM в Hub не уходит**. Пока дефект не устранен, никакая проверка PCM (и тем более Deepgram) не имеет смысла.

2. **Раздельные аудиотреки:** пока не подтверждено, что сервер отдаёт отдельный трек на каждого участника (а не общий микс). Пока это не подтверждено через `chrome://webrtc-internals` (SSRC, `packetsReceived`, `audioLevel` при изолированной речи каждого участника), раздельная транскрипция с атрибуцией невозможна.

`spikes/probe_webrtc_tracks.js` подходит только для этапа аудиотреков (подсчёт, SSRC, уровни). Он не шлёт PCM в Hub и не заменяет проверку PCM-пути. Deepgram подключать только после подтверждения корректного PCM.
