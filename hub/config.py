"""Настройки хаба. Секреты читаются только из окружения, не из аргументов и не из файлов репозитория."""
from __future__ import annotations

import os
from dataclasses import dataclass, field, fields


def merge_asr_query_params(params: dict, diarize_model: str | None, asr_extra: dict) -> dict:
    merged = dict(params)
    if diarize_model:
        merged["diarize_model"] = diarize_model
    if (
        "diarize_model" in merged
        and "diarize_model" in asr_extra
        and merged["diarize_model"] != asr_extra["diarize_model"]
    ):
        raise ValueError(
            "Конфликтующие значения diarize_model в Config и asr_extra"
        )
    merged.update(asr_extra)
    if "diarize" in merged and "diarize_model" in merged:
        raise ValueError("Нельзя задавать одновременно diarize и diarize_model")
    if "diarize_model" in merged and merged["diarize_model"] not in ("latest", "v1"):
        raise ValueError(
            "diarize_model должен быть 'latest' или 'v1', "
            f"получено {merged['diarize_model']!r}"
        )
    return merged


def _env(name: str, default, cast=str):
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    if cast is bool:
        return raw.strip().lower() in ("1", "true", "yes", "on")
    return cast(raw)


@dataclass
class Config:
    # сервер для коннекторов
    host: str = "127.0.0.1"
    port: int = 8765

    # ASR (Deepgram /v1/listen)
    asr_url: str = "wss://api.deepgram.com/v1/listen"
    asr_key: str | None = None            # DEEPGRAM_API_KEY
    model: str = "nova-3"
    language: str = "ru"
    interim: bool = False                 # писать промежуточные результаты в выход
    endpointing_ms: int = 300
    diarize_model: str | None = None      # например "latest" для потоковой диаризации
    asr_extra: dict = field(default_factory=dict)  # дополнительные query-параметры
    open_timeout_s: float = 10.0
    finalize_timeout_s: float = 1.5
    close_timeout_s: float = 3.0

    # политика соединений с ASR
    policy: str = "on_speech"             # "always" или "on_speech"
    keepalive_s: float = 4.0              # Deepgram закрывает соединение после 10 с без данных
    preroll_ms: int = 500                 # сколько звука до начала речи отправляем при открытии потока
    idle_close_s: float = 25.0            # on_speech: закрыть поток после столько секунд без речи
    gap_fill_max_ms: int = 3000           # пропуски короче этого заполняем тишиной, длиннее — новый поток
    housekeeping_s: float = 0.5

    # очереди и переподключение
    queue_max_frames: int = 500           # 10 с при кадрах по 20 мс; при переполнении теряем самые старые
    backoff_base_s: float = 0.5
    backoff_max_s: float = 8.0

    # VAD (энергетический, для on_speech и сводки)
    vad_rms_threshold: float = 250.0      # в единицах int16
    vad_hangover_ms: int = 400
    vad_min_speech_ms: int = 40

    # выход
    out_path: str | None = "out/transcripts.jsonl"
    print_transcripts: bool = True

    @classmethod
    def from_env(cls) -> "Config":
        c = cls()
        c.host = _env("LISTENER_HOST", c.host)
        c.port = _env("LISTENER_PORT", c.port, int)
        c.asr_url = _env("DEEPGRAM_URL", c.asr_url)
        c.asr_key = _env("DEEPGRAM_API_KEY", None)
        c.model = _env("DEEPGRAM_MODEL", c.model)
        c.language = _env("DEEPGRAM_LANGUAGE", c.language)
        c.interim = _env("LISTENER_INTERIM", c.interim, bool)
        c.diarize_model = _env("DEEPGRAM_DIARIZE_MODEL", c.diarize_model)
        c.policy = _env("LISTENER_POLICY", c.policy)
        c.out_path = _env("LISTENER_OUT", c.out_path)
        return c

    def validate(self) -> None:
        if self.policy not in ("always", "on_speech"):
            raise ValueError(f"policy должен быть 'always' или 'on_speech', получено {self.policy!r}")
        if self.keepalive_s >= 10:
            raise ValueError("keepalive_s должен быть меньше 10 с: иначе Deepgram закроет соединение (NET-0001)")
        if self.asr_url.startswith("wss://api.deepgram.com") and not self.asr_key:
            raise ValueError("Не задан DEEPGRAM_API_KEY (ключ только в переменной окружения)")
        merge_asr_query_params({}, self.diarize_model, self.asr_extra)


assert {f.name for f in fields(Config)}  # защита от случайной поломки dataclass
