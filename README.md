## Запуск

```bash
docker compose --env-file .env -f deploy/docker-compose.yml up -d --build
```

## Остановка

```bash
docker compose --env-file .env -f deploy/docker-compose.yml down
```


## Локальный Telegram Bot API Server

Для использования локального Telegram Bot API Server необходимо предварительно выполнить logout бота:

```bash
curl "https://api.telegram.org/bot<BOT_TOKEN>/logOut"
```
