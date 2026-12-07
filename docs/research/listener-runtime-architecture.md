# Аудит рантайма AIMEE Listener перед реализацией Supervisor

Режим: исследование, анализ исходников, архитектурное предложение. Код не менялся.
Источник правды: исходники репозитория `aimee-listener` (ветка текущая, рабочая копия).
Отчёт сохранён в `docs/research/listener-runtime-architecture.md`.

---

## Часть 1. Диагностика аудиопотока и ASR

### 1.1. Точные места в исходниках

Все приведённые ниже места находятся в `D:\MPU\2nd_year\PD\aimee-listener\hub\session.py`.

#### Счётчик `gaps_filled`

- **Место増шения:** `hub/session.py` строка 123, метод `ParticipantStream._on_frame`, ветка:
  ```python
  if gap <= self.cfg.gap_fill_max_ms:
      fill = int(gap) * BYTES_PER_MS
      await self._send(b"\x00" * fill, now)
      self.next_t_ms += int(gap)
      self.stats["gaps_filled"] += 1
  ```
- **Условие:** разрыв между меткой времени нового кадра (`t_ms`) и ожидаемой следующей меткой (`self.next_t_ms`) больше `frame_ms * 1.5` (т.е. более чем на пол кадра), но не больше `gap_fill_max_ms` (по умолчанию 3000 мс).
- **Семантика:** платформа не прислала аудиопакет в тишине (или прислала с задержкой), хаб компенсирует это тишиной (нулевыми байтами), чтобы Deepgram не потерял連続ность потока и тайминги не уехали.
- **Что обнаруживает/компенсирует:** короткие паузы в передаче от платформы (Discord не шлёт пакеты в тишине, браузерные треки могут подвисать на несколько сотен мс).
- **Влияние на передачу/распознавание:** аудио в ASR продолжается без прерывания, `next_t_ms` сдвигается вперёд на длину пропуска, абсолютные метки транскрипции (`start_ms = t0 + start`) остаются верными. Звук в пропуске заменяется тишиной — Deepgram получает «прозрачную» тишину вместо обрыва.

#### Счётчик `gaps_restarted`

- **Место増шения:** `hub/session.py` строка 127, метод `ParticipantStream._on_frame`, ветка `else` после проверки `gap_fill_max_ms`:
  ```python
  else:
      await self._close_stream()
      self.preroll = [(t_ms, pcm)]
      self.stats["gaps_restarted"] += 1
      if self.cfg.policy == "always" or speaking:
          await self._open_stream(now)
      return
  ```
- **Условие:** разрыв между метками больше `gap_fill_max_ms` (по умолчанию 3000 мс / 3 секунды).
- **Семантика:** пропуск слишком длинный для заполнения тишиной — поток ASR закрывается, открывается новый с новым `t0` (время первого кадра нового потока), буфер preroll заменяется текущим кадром.
- **Что обнаруживает/компенсирует:** длинные паузы, обрывы соединения платформы, выход участника из канала на короткое время с возвращением, когда поток в хабе всё ещё существует.
- **Влияние на передачу/распознавание:** звук за время пропуска теряется (в preroll остаётся только `preroll_ms` = 500 мс по умолчанию). Открывается новая ASR-сессия с новым `stream_id`, изменяется `t0`, поэтому абсолютные метки следующих фрагментов отсчитываются с новой точки. Может привести к потере начала следующей фразы (все preroll_ms, а не только фактический пропуск).

#### Создание и закрытие ASR-сессий

**Создание:**
- `hub/session.py` метод `ParticipantStream._open_stream(self, now)` (строки 143–168). Вызывается:
  1. Из `_on_frame` строка 113–114, когда `self.asr is None` и (`policy == "always"` или `speaking`):
     ```python
     if self.cfg.policy == "always" or speaking:
         await self._open_stream(now)
     ```
  2. Из `_on_frame` строка 128–129, после `gaps_restarted`, при тех же условиях политики.
- Внутри `_open_stream` создаётся сессия через `self.asr_factory(self.cfg, ...)` — для Deepgram это `hub/asr/deepgram.py:make_session` → `DeepgramSession(cfg, on_result)`, затем `await session.open()` (строка 148), устанавливается WebSocket к Deepgram.

**Закрытие:**
- `hub/session.py` метод `ParticipantStream._close_stream(self)` (строки 194–199). Вызывается:
  1. Из `_on_frame` строка 125 — при длинном пропуске (`gaps_restarted`).
  2. Из `_asr_lost` — косвенно: метод `_asr_lost` (строка 180) закрывает мёртвую сессию `await dead.close()` и вызывает `_schedule_retry`, позже `_open_stream` при попытке повтора.
  3. Из `_housekeeping` строка 217 — при `policy == "on_speech"` и простоя без речи дольше `idle_close_s`:
     ```python
     if self.cfg.policy == "on_speech" and now - self.last_speech > self.cfg.idle_close_s:
         await self._close_stream()
     ```
  4. Из `ParticipantStream.finish` → `_run` finally → `_close_stream` (строки 67–76, 98) — при выходе участника или остановке хаба.
- Закрытие ASR-сессии (само разрывание WebSocket с Deepgram): `hub/asr/deepgram.py` метод `DeepgramSession.close` (строки 131–160): отправляет `Finalize`, ждёт `finalize_timeout_s`, отправляет `CloseStream`, ждёт `close_timeout_s`, закрывает WebSocket, отменяет `_recv_task`.

#### События `asr_opened` и `asr_closed`

- **`asr_opened`:** `hub/session.py` строка 162, внутри `_open_stream` после успешного `session.open()`:
  ```python
  self.stats["asr_opens"] += 1
  self._lifecycle("asr_opened", detail={"stream_id": sid})
  ```
  Эмитруется через `ParticipantStream._lifecycle` (строка 245) в sink как событие `{"type": "lifecycle", "event": "asr_opened", ...}`.
- **`asr_closed`:** `hub/session.py` строка 198, внутри `_close_stream` после закрытия сессии:
  ```python
  await s.close()
  self._lifecycle("asr_closed", detail={"stream_id": self.stream_id})
  ```
- Связанные события lifecycle: `asr_reconnecting` (строка 185, в `_asr_lost`), `asr_unavailable` (строка 153, при `FatalAsrError`), `participant_joined` / `participant_left` в `hub/server.py`.

### 1.2. Почему при `LISTENER_POLICY=on_speech` сессии многократно открываются и закрываются

Механизм, описанный в исходниках:

1. `_on_frame` (`hub/session.py:100–135`) при `self.asr is None` открывает поток только при речи (`speaking` от `EnergyVad`, `hub/vad.py`) или при `policy == "always"`. При `on_speech` поток открывается с задержкой на начало речи, но с preroll (`preroll_ms=500`).

2. `_housekeeping` (`hub/session.py:201–218`) вызывается каждые `housekeeping_s` (0.5 с). При `policy == "on_speech"` и отсутствии речи дольше `idle_close_s` (25 с по умолчанию, 0.3 с в тестах `tests/test_hub.py:232`) поток закрывается:
   ```python
   if self.cfg.policy == "on_speech" and now - self.last_speech > self.cfg.idle_close_s:
       await self._close_stream()
   ```

3. Когда участник говорит снова, следующий кадр с `speaking=True` открывает новый поток (`_on_frame` строка 113–114).

**Итог:** при фрагментированной речи (короткие реплики с паузами между ними, длительностью меньше `idle_close_s`) ASR-сессия открывается и закрывается на каждую реплику. В тестах с `idle_close_s=0.3` это происходит очень часто; на продакшене с 25 с реже, но всё равно при паузах между репликами дольше 25 с.

Проблемы:
- Потеря начала каждой новой фразы: сохраняется только `preroll_ms` (500 мс) до начала речи; всё, что было раньше в тишине, не попадает в ASR.
- Лишние открытия/закрытия WebSocket к Deepgram — дополнительные сетевые круги, возможно лимиты одновременных потоков (150 pay-as-you-go, 225 Growth по данным `docs/solo-runbook.md` §2.4).
- Каждый новый поток — новый `t0`, новый `stream_id`, фрагментация временной шкалы транскрипции одного участника.

### 1.3. Способы уменьшить ненужное пересоздание ASR-сессий без потери начала/конца фрагментов

(Архитектурное предложение, не реализовано в коде.)

1. **Увеличить `idle_close_s`** или сделать его dépendent от длительности последней реплики. Если пауза короче, например, 2–3 секунд, поток не закрывать — держать с `KeepAlive`. Это не потеряет конец фразы, если речь возобновится быстро.

2. **Гибридная политика:** при `on_speech` не закрывать поток сразу после `idle_close_s`, а переводить в «режим ожидания» с `KeepAlive` ещё на N секунд. Если речь возобновится — продолжать тот же поток (нет нового `t0`, нет потери preroll). Если тишина затянулась — закрыть.

3. **Увеличить `preroll_ms`** (сейчас 500 мс) для лучшего захвата начала фразы при повторном открытии. Стоимость — лишние 0.5–1 секунды аудио в каждую ASR-сессию, но начало фразы не теряется.

4. **VAD-сглаживание:** не закрывать поток при первой же короткой паузе внутри реплики (паузы между словами, фразами). `EnergyVad` уже имеет `hangover_ms=400`, но `_housekeeping` смотрит на `now - self.last_speech` без учёта коротких пауз внутри фразы. Можно добавить минимальную длительность речи перед открытием (`vad_min_speech_ms` уже есть) и минимальную паузу перед закрытием.

5. **A/B-тест (предложение, не проводился):** сравнить `on_speech` (текущий) с режимом «непрерывная сессия на время участия» (`always` на уровне участника, но с VAD-фильтрацией отправляемого аудио). Метрики: потеря начала/конца фраз, задержка транскрипции, число открытий/закрытий ASR, продолжительность переданного аудио, стоимость Deepgram, поведение при длительном молчании. Один и тот же записанный PCM-вход должен подаваться на оба варианта. Текущую политику без измерений не менять (`AGENTS.md` правило, `docs/solo-runbook.md` §4 и §8).

---

## Часть 2. Аудит конфигурации

### 2.1. Категория 1 — Секреты

| Параметр | Где задаётся сейчас | Где читается | Где должен задаваться в целевой архитектуре |
|---|---|---|---|
| `DEEPGRAM_API_KEY` | `.env` (корень), только переменная окружения; `.env.example` — только имя | `hub/config.py:63` (`_env("DEEPGRAM_API_KEY", None)`), `hub/config.py:76` валидация | Переменная окружения или секрет-менеджер ОС при запуске Listener-сервиса. Не в аргументах CLI, не в репозитории. |
| `DISCORD_TOKEN` | `connectors/discord/.env` (реальный файл не читался по правилу секретов; `.env.example` содержит только имя) | `connectors/discord/connect.js:20` (`process.env.DISCORD_TOKEN`) | Переменная окружения при запуске Discord-коннектора. Не в `.env` по умолчанию с valores. |
| その他 (будущие): пароли/токены MTS Link, Telemost, API-ключи AIMEE Core | — | — | Переменные окружения или секретный файл вне репозитория (`.gitignore`). |

### 2.2. Категория 2 — Общая конфигурация Listener (запуск сервиса)

Все настройки ниже читаются из `hub/config.py` (`Config.from_env`, строки 58–69) и переопределяются CLI-флагами в `hub/__main__.py` (строки 37–67).

| Параметр | Где задаётся сейчас | Где читается | Где должен задаваться в целевой архитектуре |
|---|---|---|---|
| `host` | `.env` (`LISTENER_HOST`), default `127.0.0.1` | `hub/config.py:20`, `hub/server.py:32` | CLI/ENV Supervisor'а при запуске Hub |
| `port` | `.env` (`LISTENER_PORT`), default 8765 | `hub/config.py:21`, `hub/server.py:32–33` | CLI/ENV Supervisor'а; порт Hub должен быть известен коннекторам (`HUB_URL`) |
| `asr_url` | `.env` (`DEEPGRAM_URL`), default `wss://api.deepgram.com/v1/listen` | `hub/config.py:24`, `hub/asr/deepgram.py:37–51` | Общая конфигурация Listener, ENV |
| `model` | `.env` (`DEEPGRAM_MODEL`), default `nova-3` | `hub/config.py:26`, `hub/asr/deepgram.py:39` | Общая конфигурация Listener, ENV |
| `language` | `.env` (`DEEPGRAM_LANGUAGE`), default `ru` | `hub/config.py:27`, `hub/asr/deepgram.py:40` | Общая конфигурация Listener, ENV |
| `interim` | `.env` (`LISTENER_INTERIM`), default `False` | `hub/config.py:28`, `hub/asr/deepgram.py:44` | Общая конфигурация Listener |
| `endpointing_ms` | default 300 (нет ENV) | `hub/config.py:29`, `hub/asr/deepgram.py:48` | Общая конфигурация Listener |
| `asr_extra` | default `{}` (нет ENV) | `hub/config.py:30`, `hub/asr/deepgram.py:49` | Общая конфигурация Listener |
| `open_timeout_s` | default 10.0 (нет ENV) | `hub/config.py:31`, `hub/asr/deepgram.py:61` | Общая конфигурация Listener |
| `finalize_timeout_s` | default 1.5 (нет ENV) | `hub/config.py:32`, `hub/asr/deepgram.py:140` | Общая конфигурация Listener |
| `close_timeout_s` | default 3.0 (нет ENV) | `hub/config.py:33`, `hub/asr/deepgram.py:145` | Общая конфигурация Listener |
| `policy` | `.env` (`LISTENER_POLICY`), default `on_speech` | `hub/config.py:36`, `hub/session.py:113,128,216` | Общая конфигурация Listener; в будущем может переопределяться на сессию |
| `keepalive_s` | default 4.0 (нет ENV) | `hub/config.py:37`, `hub/session.py:208` | Общая конфигурация Listener |
| `preroll_ms` | default 500 (нет ENV) | `hub/config.py:38`, `hub/session.py:138` | Общая конфигурация Listener; можно тоньше настраивать на сессию |
| `idle_close_s` | default 25.0 (нет ENV) | `hub/config.py:39`, `hub/session.py:216` | Общая конфигурация Listener; кандидатом на перенос в параметры сессии |
| `gap_fill_max_ms` | default 3000 (нет ENV) | `hub/config.py:40`, `hub/session.py:119` | Общая конфигурация Listener |
| `housekeeping_s` | default 0.5 (нет ENV) | `hub/config.py:41`, `hub/session.py:84` | Внутренний параметр хаба |
| `queue_max_frames` | default 500 (нет ENV) | `hub/config.py:44`, `hub/session.py:36` | Внутренний параметр хаба |
| `backoff_base_s` | default 0.5 (нет ENV) | `hub/config.py:45`, `hub/session.py:190` | Внутренний параметр хаба |
| `backoff_max_s` | default 8.0 (нет ENV) | `hub/config.py:46`, `hub/session.py:190` | Внутренний параметр хаба |
| `vad_rms_threshold` | default 250.0 (нет ENV) | `hub/config.py:49`, `hub/session.py:37` | Параметр VAD, может быть на сессию |
| `vad_hangover_ms` | default 400 (нет ENV) | `hub/config.py:50`, `hub/session.py:37` | Параметр VAD |
| `vad_min_speech_ms` | default 40 (нет ENV) | `hub/config.py:51`, `hub/session.py:37` | Параметр VAD |
| `out_path` | `.env` (`LISTENER_OUT`), default `out/transcripts.jsonl` | `hub/config.py:54`, `hub/__main__.py:19` | Целевой сink (JSONL / Redis Stream / HTTP callback) — настраивается при запуске сервиса |
| `print_transcripts` | default `True` (нет ENV) | `hub/config.py:55`, `hub/__main__.py:19` | Флаг CLI/логирования сервиса |

Примечание: `Config.validate` (`hub/config.py:71–77`) проверяет `policy`, `keepalive_s < 10`, наличие `DEEPGRAM_API_KEY` для `wss://api.deepgram.com`.

### 2.3. Категория 3 — Параметры отдельной сессии

| Параметр | Где задаётся сейчас | Где читается | Где должен задаваться в целевой архитектуре |
|---|---|---|---|
| `platform` | Discord: хардкод `"discord"` в `connectors/discord/connect.js:209`; Browser: CLI `--platform` (`connectors/browser/connect.js:20`); тесты: `"file"` | `hub/wire.py:47` (`PLATFORMS`), `hub/session.py:29` | Передаётся при создании сессии через API AIMEE Core → Session Manager → коннектор |
| `guild_id` | `GUILD_ID` из `connectors/discord/.env` (фиксировано), читается `connectors/discord/connect.js:219` | `connectors/discord/connect.js:219` (`client.guilds.fetch(GUILD_ID)`) | **Должно определяться динамически из Discord interaction `/aimee join`**, а не из глобального `.env`. Session Manager передаёт коннектору как аргумент/ENV при запуске сессии. |
| `voice_channel_id` | `VOICE_CHANNEL_ID` из `connectors/discord/.env` (фиксировано), читается `connectors/discord/connect.js:220–221` | `connectors/discord/connect.js:220` (`joinVoiceChannel({channelId: VOICE_CHANNEL_ID, guildId: GUILD_ID, ...})`) | **Должно определяться динамически из Discord interaction `/aimee join`** (канал, в котором находится пользователь). Передаётся коннектору при запуске сессии. |
| `room_id` | Discord: `ROOM_ID = VOICE_CHANNEL_ID` (`connectors/discord/connect.js:22`); Browser: из URL (`connectors/browser/connect.js:27`); тесты: `"r1"` | `hub/server.py:74` (`key = (platform, room_id, p["id"])`), `hub_client.js:23` | URL/идентификатор встречи из создания сессии. Для Discord — voice_channel_id; для браузерных платформ — meeting URL. |
| `meeting_url` | Browser: CLI `--url` (`connectors/browser/connect.js:21`) | `connectors/browser/connect.js:98` (`page.goto(url)`) | Параметр создания сессии (MTS Link / Telemost). |
| `session_id` | Нет в текущей реализации (нет понятия «сессия» как сущности) | — | Генерируется Session Manager при создании сессии через API; связывает коннектор, потоки хаба и транскрипции. |
| `HUB_URL` | `connectors/discord/connect.js:21` (`process.env.HUB_URL` или `127.0.0.1:8765`); `connectors/browser/connect.js:22` | `hub_client.js:5` | Адрес Hub, известен Supervisor'у; передаётся коннектору при запуске |

### 2.4. GUILD_ID и VOICE_CHANNEL_ID — особое внимание

- **Текущее состояние:** жёстко заданы в `connectors/discord/.env` (`GUILD_ID`, `VOICE_CHANNEL_ID`), читаются в `connectors/discord/connect.js:20` и используются в `connectors/discord/connect.js:219–227` при входе бота. Это означает, что один запущенный коннектор обслуживает только один фиксированный сервер и один фиксированный канал.
- **Целевое состояние:** при вызове `/aimee join` в Discord interaction AIMEE Core (или Session Manager) знает `guild_id` и `voice_channel_id` из объекта interaction. Эти значения передаются в Listener (Session Manager) как параметры сессии. Session Manager запускает (или переиспользует) Discord-коннектор с этими значениями через аргументы командной строки или ENV переменные, а не через глобальный `.env`.
- **Возможная реализация:** добавить в `connectors/discord/connect.js` поддержку `--guild-id` и `--voice-channel-id` (или ENV `GUILD_ID`/`VOICE_CHANNEL_ID` с приоритетом аргументов CLI над `.env`). Коннектор запускается Supervisor'ом/Session Managerом отдельно на каждую сессию (или переиспользуется, если тот же бот уже в том же канале — требует мульти-канальной поддержки, которой сейчас нет).

---

## Часть 3. Supervisor и Session Manager

### 3.1. Требования (из контекста)

- Запуск Listener одной командой.
- Управление запуском и остановкой Hub и коннекторов.
- Проверка готовности компонентов.
• Обслуживание нескольких независимых встреч.
- Корректная остановка конкретной сессии.
- Статус сессий.
- Передача транскрипций в AIMEE Core.
- Аудиофреймы **не** передаются через Supervisor.

### 3.2. Разделение ответственности (предложение, не реализовано)

| Компонент | Ответственность | Не делает |
|---|---|---|
| **Supervisor** | Точка входа одной командой; запуск/остановка Hub и коннекторов как дочерних процессов; health-check (порт Hub отвечает, коннектор подключился); сигналы SIGINT/SIGTERM → graceful shutdown всех компонентов; реестр запущенных процессов (PID → компонент/сессия) | Не видит и не пропускает через себя аудиофреймы; не принимает решение о начале/конце речи; не парсит транскрипции |
| **Session Manager** | Сущность «сессия встречи» (создать, остановить, статус); маппинг `session_id → {platform, room_id, connector_process, hub_streams}`; приём команд от AIMEE Core (`create_session`, `get_status`, `stop_session`); запуск остановки конкретного коннектора и закрытие потоков в Hub для этой сессии | Не обрабатывает аудио; не подключается к Deepgram напрямую |
| **Hub** | Вебсокет-сервер для коннекторов; по одному потоку `ParticipantStream` на участника; VAD, заполнение пропусков, переподключение ASR; eventos `transcript` и `lifecycle` в sink | Не управляет процессами; не знает о `session_id` AIMEE Core (знает только `room_id` и `platform`) |
| **Connector** (Discord / Browser / File) | capture аудио с платформы, ресэмплинг в PCM 16 кГц моно, отправка кадров в Hub, события входа/выхода участников | Не знает о Supervisor/Session Manager (запускается ими, но общается только с Hub); не принимает аудио от Hub |
| **ASR Provider** (Deepgram / позже локальный) | одно WebSocket-соединение на участника, отправка аудио, приём результатов `AsrResult` | Не управляется Supervisor'ом напрямую (управляется через Hub → `ParticipantStream` → `asr_factory`) |

### 3.3. Взаимодействие (поток данных, аудио не через Supervisor)

```
AIMEE Core ──HTTP/WebSocket──▶ Session Manager
       │                         │
       │                         ▼
       │                   Supervisor запускает/останавливает
       │                         │
       │              ┌──────────┴──────────┐
       │              ▼                     ▼
       │           Hub (WS)          Коннектор Discord/браузера
       │              │                     │
       │              │  аудиофреймы (не через Supervisor)
       │              │────────────────────▶│
       │              │                     │
       │              ▼                     ▼
       │        ParticipantStream        Platform audio
       │        ───▶ Deepgram (WS)       capture
       │              │
       │              ▼ transcript events
       │        Sink (JSONL / Redis / HTTP callback)
       │              │
       │              ▼
       │        AIMEE Core (транскрипции)
```

- Коннектор общается с Hub напрямую по WebSocket (`connectors/common/hub_client.js` → `hub/server.py`).
- Hub шлёт события `transcript`/`lifecycle` в `sink` (`hub/sinks.py`). Для интеграции с AIMEE Core добавляется новый сink (Redis Stream или HTTP callback) с тем же методом `emit` — без изменения Hub.
- Session Manager подписывается на события sink (или читает их) и отсылает транскрипции в AIMEE Core по согласованному контракту.

### 3.4. Управление процессами Node.js из Python-сервиса

Listener — standalone Python-сервис. Supervisor использует `subprocess.Popen` (или `asyncio.create_subprocess_exec`) для запуска:
1. `python -m hub` — Hub.
2. `node connectors/discord/connect.js` — Discord-коннектор (с `--guild-id`, `--voice-channel-id`, `HUB_URL`, `DISCORD_TOKEN`).
3. `node connectors/browser/connect.js --platform X --url Y` — браузерный коннектор.

Готовность компонентов проверяется:
- Hub: TCP-порт открыт, WebSocket отвечает (или первый успешный `connect` от коннектора).
- Коннектор: stdout-сообщение «бот в канале» / «входящий аудиотрек» / ошибка запуска; Supervisor ждёт `N` секунд и проверяет, что процесс не завершился с ошибкой.

### 3.5. Логические модули одного процесса Listener Runtime (предложение)

Listener Runtime — один Python-процесс на asyncio, внутри которого выделяются логические модули:

- **Configuration Manager** — чтение и валидация общей конфигурации Listener (см. Часть 2.2), секретов из окружения, параметров по умолчанию. Не знает о отдельных сессиях.
- **Session Registry** — реестр активных встреч. Хранит маппинг `session_id → {platform, room_id (platform_room_id), connector_process, hub_streams, status}`. `session_id` и `platform_room_id` — разные понятия: `session_id` генерируется Listener Runtime при создании встречи, `platform_room_id` — идентификатор на стороне платформы (для Discord — `voice_channel_id`, для браузерных платформ — URL встречи).
- **Process Manager** — запуск и остановка Hub (отдельный процесс) и коннекторов (дочерние процессы Node.js). Контролирует readiness (порт Hub, stdout коннектора), graceful shutdown по SIGINT/SIGTERM, перезапуск при падении.
- **API** — HTTP-интерфейс (create / get status / stop сессии) и приём событий транскрипции от Hub/sink для передачи в AIMEE Core.

Hub остаётся отдельным компонентом (отдельный процесс `python -m hub`), с которым Listener Runtime и коннекторы общаются по WebSocket. Аудиофреймы не проходят через API, Session Registry или Process Manager — они идут напрямую Connector → Hub → Deepgram.

**Discord Connector** рассматривается как долгоживущий процесс с потенциальной поддержкой нескольких сессий (несколько голосовых каналов одновременно). Требует доработки: сейчас привязан к одному фиксированному `GUILD_ID`/`VOICE_CHANNEL_ID` из `.env`.

**Browser-based коннекторы** (MTS Link, Telemost) могут работать в изолированных worker-процессах по одной встрече на процесс (изоляция профилей Chromium, отдельные `--profile-dir`).

**Обратная совместимость:** `room_id = session_id` рассматривается как адаптер обратной совместимости (Hub по-прежнему ключится по `room_id`, а Session Registry дополнительно хранит `session_id`). Это не реализованное изменение, а возможная схема перехода.

---

## Часть 4. Интерфейс интеграции с AIMEE Core

### 4.1. Минимальный API (предложение, не реализовано)

Listener запускается как отдельный Python-сервис (например, на порту 8080 HTTP + WebSocket для событий).

**Создание сессии**
```
POST /sessions
Body: {
  "platform": "discord" | "telemost" | "mtslink",
  "room_id": "...",               // для Discord: voice_channel_id; для браузеров: meeting URL
  "guild_id": "...",              // только Discord, из interaction /aimee join
  "voice_channel_id": "...",      // только Discord, из interaction /aimee join
  "meeting_url": "...",           // только telemost/mtslink
  "policy": "on_speech" | "always",
  "language": "ru",
  "model": "nova-3"
}
Response: { "session_id": "...", "status": "starting", "hub_url": "ws://127.0.0.1:8765" }
```

**Получение статуса**
```
GET /sessions/{session_id}
Response: {
  "session_id": "...",
  "status": "starting|running|stopped|error",
  "platform": "...",
  "room_id": "...",
  "participants": [{"id": "...", "name": "...", "asr_opened": true}],
  "uptime_s": ...,
  "error": "..."
}
```

**Завершение сессии**
```
DELETE /sessions/{session_id}
Response: { "session_id": "...", "status": "stopped" }
```
Сессия останавливается: Session Manager закрывает коннектор (`roomEnded` + закрытие 브라узера/Discord connection) и потоки в Hub (`participant_left` для каждого участника, затем `room_ended`).

**Передача событий транскрипции**
Hub шлёт события `transcript` в сink. Для AIMEE Core добавляется HTTP/WebSocket-получатель (или Redis Stream) с полями по `contract/transcript.schema.json`:
`v, type, platform, room_id, participant {id, name, id_source}, text, is_final, speech_final, start_ms, end_ms, confidence, source, stream_id`.

Альтернативно — Session Manager читает JSONL/WebSocket sink и ретранслирует в AIMEE Core. Формат и темы согласуются с `aimee-gateway` (пока не зафиксированы, см. `README.md`).

### 4.2. Запуск как отдельного Python-сервиса managing Node.js-коннекторов

- Точка входа: новый модуль, например `supervisor/__init__.py` или `scripts/supervisor.py` (предложение), вызывающий `python -m hub` и `node ...` через `asyncio.create_subprocess_exec`.
-ENV-переменные (`DISCORD_TOKEN`, `DEEPGRAM_API_KEY`, `HUB_URL`) передаются дочерним процессам через `env` параметра `Popen`.
- Логи коннекторов собираются Supervisor'ом (stdout/stderr) для диагностики, но не смешиваются с аудиотрактом.
- Один экземпляр Hub обслуживает все коннекторы (как сейчас: `Hub.streams` ключом `(platform, room_id, participant_id)`), что позволяет нескольким встречам одновременно.

---

## Часть 5. Рекомендуемая последовательность реализации

### Этап 1. Стабилизация текущего MVP (код не меняется в рамках этого аудита, планируется)

1. Discord live-тест от 06.12.2026 подтверждён: подключение, приём аудио двух пользователей, отдельные participant ID, выход и повторный вход, реальный Deepgram с русскими транскрипциями. Собирать метрики `gaps_filled` / `gaps_restarted` на живом аудио (пока не собирались).
2. Оценить `on_speech` через A/B-тест (см. Часть 1.3, пункт 5) — без изменения политики до измерений.
3. Добавить логирование/метрики счётчиков (`gaps_filled`, `gaps_restarted`, `asr_opens`, `asr_reconnects`) в лог при `participant_left` (уже есть `dict(s.stats)` в `hub/server.py:110`).

### Этап 2. Единый локальный запуск

Один скрипт/команда запускает Hub + выбранный коннектор(ы) с общим `.env`. CLI флаги Hub (`--host`, `--port`, `--policy`) и аргументы коннектора (`--guild-id`, `--voice-channel-id`, `--platform`, `--url`) передаются единообразно. Коннекторы запускаются из той же рабочей директории, что и Hub, чтобы `HUB_URL` указывал на локальный порт.

### Этап 3. Реализация Supervisor

- Python-точка входа одной командой.
- Запуск `python -m hub` как дочернего процесса.
- Запуск `node connectors/discord/connect.js` и/или `node connectors/browser/connect.js` как дочерних процессов.
- Health-check: порт Hub, процесс коннектора не упал.
- Graceful shutdown по SIGINT/SIGTERM.
- **Аудио не проходит через Supervisor.**

### Этап 4. Session Manager

- Сущность сессии (`session_id`), маппинг на процессы коннекторов и потоки Hub.
- API: create / get status / stop.
- Остановка конкретной сессии без остановки всего Listener.
- Статус участников и ASR-потоков внутри сессии.

### Этап 5. Интеграция с AIMEE Core

- HTTP API Listener (создание/статус/завершение сессии).
- WebSocket/Redis Stream для событий транскрипции (`transcript`, `lifecycle`) по контракту `contract/`.
- Адаптер в `aimee-gateway` (отдельная задача, не часть Listener).
- Для Discord: `guild_id` / `voice_channel_id` приходят из interaction `/aimee join`, а не из `.env`.

### Ограничение

Не предлагается переписывать уже работающий аудиотракт (Hub → ParticipantStream → Deepgram, VAD, заполнение пропусков, переподключение). Изменения касаются только управления процессами, конфигурацией сессий и интерфейсом наружу.

---

## Что проверено исходниками, а что архитектурное предложение

**Проверено исходниками (факты):**
- Место и условия увеличения `gaps_filled` (`hub/session.py:119–123`), `gaps_restarted` (`hub/session.py:124–129`).
- Создание ASR-сессий в `_open_stream` (`hub/session.py:143–168`), закрытие в `_close_stream` (`hub/session.py:194–199`).
- События `asr_opened` (`hub/session.py:162`) и `asr_closed` (`hub/session.py:198`) через `_lifecycle` (`hub/session.py:245–257`).
- `_housekeeping` закрывает поток при `on_speech` + простоя (`hub/session.py:216–217`).
- VAD `EnergyVad` (`hub/vad.py`), порог 250, hangover 400 мс, min speech 40 мс.
- Конфигурация `Config` (`hub/config.py`), все ENV-имена, валидация.
- `GUILD_ID` / `VOICE_CHANNEL_ID` хардкод в `connectors/discord/.env` и чтение в `connectors/discord/connect.js:20–27, 219–227`.
- Контракт кадров `hub/wire.py`, `connectors/common/wire.js`, `connectors/common/hub_client.js`.
- Схемы `contract/transcript.schema.json`, `contract/lifecycle.schema.json`.
- Hub `server.py` — ключ потока `(platform, room_id, participant_id)`, `participant_left` закрывает поток (`hub/server.py:105–111`).
- Тесты `tests/test_hub.py` покрывают `on_speech`, preroll, idle_close, gaps, переподключение (на моке Deepgram, не на настоящем).
- Live-тест Discord от 06.12.2026 подтверждён: подключение к реальному голосовому каналу, приём аудио двух пользователей в одной комнате, отдельные participant ID, выход и повторный вход участников, передача реального аудиосигнала в Deepgram, русские транскрипции с временными метками. Mock и настоящий Deepgram проверены в разных запусках.

**Архитектурное предложение (не реализовано, не проверено кодом):**
- Supervisor, Session Manager, разделение ответственности (Часть 3).
- API интеграции с AIMEE Core (Часть 4).
- Динамическое `GUILD_ID`/`VOICE_CHANNEL_ID` из Discord interaction (Часть 2.4).
- Способы уменьшения пересоздания ASR-сессий (Часть 1.3).
- Запуск Listener как отдельного Python-сервиса, управляющего Node.js-коннекторами (Часть 4.2).
- Логические модули одного процесса Listener Runtime (Часть 3.5).
- Последовательность реализации (Часть 5).

---

## Результаты live-тестирования (06.12.2026)

| Проверка | Результат | Источник |
|---|---|---|
| Discord Connector подключился к реальному голосовому каналу | Подтверждено | Live-тест 06.12.2026 |
| Приём аудио двух пользователей в одной комнате | Подтверждено | Live-тест 06.12.2026 |
| Отдельные participant ID | Подтверждено | Live-тест 06.12.2026 |
| Выход и повторный вход участников | Подтверждено | Live-тест 06.12.2026 |
| Hub передавал реальный аудиосигнал в Deepgram | Подтверждено | Live-тест 06.12.2026 |
| Deepgram вернул русские транскрипции с временными метками | Подтверждено | Live-тест 06.12.2026 |
| Mock и настоящий Deepgram проверены в разных запусках | Подтверждено | Live-тест 06.12.2026 |
| Две независимые комнаты одновременно | Не проверено | — |
| Browser-коннектор Telemost / MTS Link live-тест | Не проведен | — |
| Раздельные аудиотреки на браузерных платформах | Не подтверждено | — |

Не заявлять о проверке двух независимых комнат одновременно — это ещё не сделано.

---

## Известные ограничения (текущие, из исходников)

- Discord Connector теперь привязан к одному фиксированному `GUILD_ID`/`VOICE_CHANNEL_ID` из `.env`; поддержка нескольких каналов требует доработки (см. Часть 2.4).
- Нет аутентификации коннекторов к Hub (Hub слушает `127.0.0.1`) — `README.md:125`.
- Нет Redis Stream / HTTP sink для AIMEE Core — только JSONL и консоль — `hub/sinks.py:1`, `README.md:124`.
- `session_id` как сущности не существует — нет понятия сессии встречи в коде.
- Browser-коннектор (Telemost/MTS Link) не проходил live-тест; раздельные треки не подтверждены — `connectors/browser/connect.js:4`, `README.md:17`.
- Hub и коннекторы пока запускаются вручную в разных терминалах — нет единого процесса Listener Runtime.

---