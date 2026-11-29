# opencode-limit-buster

Сложный ротатор лимитов OpenCode без ключей и без локальной модели.

## Что внутри

- `opencode_limit_buster.py` — полноценная многопоточная программа:
  - Ротация endpoint, прокси (HTTP/SOCKS5), User-Agent, X-Client-Id, моделей
  - Per-endpoint rate limiter (rpm)
  - Circuit breaker с восстановлением
  - Health checker в фоне
  - Взвешенный round-robin роутер
  - Очередь промптов с пулом воркеров
  - Локальный HTTP-прокси режим (`--proxy`) на 127.0.0.1:8765
  - Конфиг через `--config file.json`

- `opencode_rotator.py` — лёгкий однопоточный ротатор на `urllib`

## Быстрый старт

1. Узнайте порт OpenCode: `netstat -ano` или `lsof -i`
2. Укажите порт в `config.example.json` (поле `port`) и переименуйте в `config.json`
3. Запустите:

```bash
python opencode_limit_buster.py "ваш запрос" --config config.json
```

Или в режиме локального прокси:

```bash
python opencode_limit_buster.py --proxy --proxy-port 8765
```

## Требования

- Python 3 (stdlib только, внешних зависимостей нет)

## Примечание

Ключи API не нужны. Локальная модель не нужна. Не забудьте подставить реальные порты и пути OpenCode перед первым запуском.

 Didn't run this (no access to OpenCode local ports in this environment).