# Lecture Assistant

Telegram-бот, который превращает аудио/видео-записи лекций в учебные конспекты в формате Markdown.

Пользователь отправляет боту запись лекции. Бот распознаёт речь, превращает транскрипцию в связный конспект с заголовками, определениями, теоремами и формулами в LaTeX и присылает готовый `.md`-файл обратно в чат.

## Как это работает

Обработка разбита на три независимых сервиса, которые обмениваются событиями через NATS JetStream:

```text
bot ──► [lecture.uploaded] ──► transcriber ──► [lecture.transcribed]
                                                    │
bot ◄── [lecture.summarized] ◄── summarizer ◄───────┘
```

### Хранилище

Состояние задач и файлы хранятся в NATS JetStream, настраиваются скриптом `init-nats.sh`:

- стрим `lecture-events` с сообщениями `lecture.*`;
- KV-хранилище `lecture-info` со статусом каждой задачи;
- Object Store `lecture-files` с аудио, транскрипциями и конспектами.

Все данные хранятся 1 день (TTL `1d`).

## Требования

- Docker;
- Telegram-бот и его токен от [@BotFather](https://t.me/BotFather);
- `api_id` и `api_hash` приложения на [my.telegram.org](https://my.telegram.org);
- аккаунт Yandex Cloud с доступом к SpeechKit и Object Storage;
- ключ API к LLM, совместимый с OpenAI Chat Completions.

## Установка

Клонируйте репозиторий:

```bash
git clone https://github.com/yarqr/lecture-assistant
cd lecture-assistant
```

Создайте файл конфигурации из шаблона и заполните его:

```bash
cp .example.env .env
```

### Переход с облачного Bot API

Локальный Telegram Bot API Server работает только после того, как бот вышел из облачного API. Выполните одноразовый запрос:

```bash
curl "https://api.telegram.org/bot<BOT_TOKEN>/logOut"
```

## Запуск

Запуск всех сервисов в фоне:

```bash
docker compose --env-file .env -f deploy/docker-compose.yaml up -d --build
```

Остановка:

```bash
docker compose --env-file .env -f deploy/docker-compose.yaml down
```

## Использование

1. Откройте диалог с ботом и отправьте `/start`.
2. Отправьте аудио или видео.
3. Дождитесь, пока статус в сообщении дойдёт до `✅ Готово!`. В ответ придёт файл `lecture.md`.

## Тестирование

Установите зависимости для разработки (нужен [uv](https://docs.astral.sh/uv/)):

```bash
uv sync --all-groups
```

Запуск тестов:

```bash
uv run pytest
```
