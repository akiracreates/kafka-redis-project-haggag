# Kafka + Redis Event Processing System

## Описание проекта

Проект представляет собой систему потоковой обработки пользовательских событий с использованием Apache Kafka и Redis.

Система принимает события пользователей через API или через Python producer, отправляет их в Kafka-топик, после чего отдельный consumer читает сообщения из Kafka и сохраняет обработанные данные в Redis.

Redis используется для быстрого хранения последних событий и статистики. Kowl используется для визуального просмотра Kafka-топиков и сообщений.

## Тема проекта

**Система потоковой обработки пользовательских событий с использованием Kafka и Redis**

## Цель проекта

Разработать рабочий прототип системы, которая позволяет:

* отправлять пользовательские события в Kafka;
* обрабатывать события с помощью Python consumer;
* сохранять последние события в Redis;
* формировать простую статистику по событиям;
* просматривать сообщения через Kowl;
* получать данные через FastAPI.

## Задачи проекта

1. Спроектировать архитектуру системы с использованием Kafka и Redis.
2. Настроить Docker Compose для запуска Kafka, Zookeeper, Redis и Kowl.
3. Создать Kafka-топик для пользовательских событий.
4. Реализовать API на FastAPI для отправки событий в Kafka.
5. Реализовать consumer на Python для чтения событий из Kafka.
6. Реализовать сохранение последних событий и статистики в Redis.
7. Проверить работу системы через Swagger, Kowl и командную строку.

## Используемые технологии

* **Python** — основной язык разработки.
* **FastAPI** — создание API для отправки событий и получения данных.
* **Apache Kafka** — брокер сообщений для потоковой передачи событий.
* **Zookeeper** — координация работы Kafka.
* **Redis** — быстрое хранилище для последних событий и статистики.
* **Kowl** — веб-интерфейс для просмотра Kafka-топиков и сообщений.
* **Docker Compose** — запуск инфраструктуры проекта.
* **kafka-python** — библиотека Python для работы с Kafka.
* **redis-py** — библиотека Python для работы с Redis.

## Архитектура проекта

```text
Client / Swagger / producer.py
          ↓
      FastAPI API
          ↓
Kafka topic: project-events-haggag
          ↓
   Python consumer.py
          ↓
        Redis
          ↓
FastAPI endpoints: /events/latest, /stats
```

## Логика работы системы

1. Пользователь отправляет событие через Swagger или скрипт `producer.py`.
2. Событие отправляется в Kafka-топик `project-events-haggag`.
3. Скрипт `consumer.py` читает сообщения из Kafka.
4. Consumer сохраняет последние события в Redis.
5. Redis хранит:

   * последние обработанные события;
   * общее количество событий;
   * количество событий по каждому типу.
6. Через API можно получить последние события и статистику.
7. Через Kowl можно визуально проверить сообщения в Kafka.

## Структура проекта

```text
kafka-redis-project-haggag/
├── docker-compose.yaml
├── config.py
├── main.py
├── consumer.py
├── producer.py
├── requirements.txt
├── README.md
└── .gitignore
```

## Описание файлов

### docker-compose.yaml

Файл для запуска инфраструктуры проекта:

* Zookeeper
* Kafka
* Redis
* Kowl

### config.py

Файл с основными настройками проекта:

* адрес Kafka;
* имя Kafka-топика;
* настройки Redis;
* ключи Redis для хранения событий и статистики.

### main.py

FastAPI-приложение.

Основные функции:

* отправка события в Kafka;
* получение последних событий из Redis;
* получение статистики из Redis;
* очистка Redis-кэша.

### consumer.py

Python consumer, который:

* подключается к Kafka;
* читает сообщения из топика `project-events-haggag`;
* сохраняет события в Redis;
* обновляет статистику.

### producer.py

Python producer, который отправляет несколько тестовых событий в Kafka.

### requirements.txt

Список Python-зависимостей проекта.

## Запуск проекта

### 1. Клонирование репозитория

```bash
git clone https://github.com/YOUR_USERNAME/kafka-redis-project-haggag.git
cd kafka-redis-project-haggag
```

Если проект уже находится локально, достаточно перейти в папку:

```bash
cd ~/kafka-redis-project-haggag
```

### 2. Запуск Docker Compose

```bash
docker compose up -d
```

Проверка запущенных контейнеров:

```bash
docker compose ps
```

Должны быть запущены сервисы:

```text
zookeeper
kafka
redis
kowl
```

### 3. Создание Kafka-топика

```bash
docker compose exec kafka kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic project-events-haggag \
  --partitions 3 \
  --replication-factor 1
```

Если топик уже существует, можно продолжать работу.

Проверка списка топиков:

```bash
docker compose exec kafka kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --list
```

### 4. Создание и активация виртуального окружения

```bash
python3 -m venv .venv
source .venv/bin/activate
```

### 5. Установка зависимостей

```bash
python -m pip install -r requirements.txt
```

Если файла `requirements.txt` еще нет:

```bash
python -m pip install fastapi uvicorn kafka-python redis
python -m pip freeze > requirements.txt
```

## Запуск приложения

Для демонстрации проекта удобно использовать три терминала.

### Терминал 1 — Docker services

```bash
cd ~/kafka-redis-project-haggag
docker compose ps
```

Все сервисы должны быть в состоянии `Up`.

### Терминал 2 — Consumer

```bash
cd ~/kafka-redis-project-haggag
source .venv/bin/activate
python consumer.py
```

Consumer должен вывести:

```text
Consumer started. Listening to topic: project-events-haggag
```

Этот терминал нужно оставить открытым, чтобы consumer продолжал слушать Kafka.

### Терминал 3 — FastAPI

```bash
cd ~/kafka-redis-project-haggag
source .venv/bin/activate
python -m uvicorn main:app --reload
```

После запуска API будет доступно по адресу:

```text
http://127.0.0.1:8000
```

Swagger-документация доступна по адресу:

```text
http://127.0.0.1:8000/docs
```

Kowl доступен по адресу:

```text
http://localhost:8080
```

## API Endpoints

### GET /

Проверка работы API.

Пример ответа:

```json
{
  "status": "running",
  "project": "Kafka + Redis event processing system",
  "kafka_topic": "project-events-haggag",
  "redis": "localhost:6379"
}
```

### POST /events/send

Отправка пользовательского события в Kafka.

Пример JSON-запроса:

```json
{
  "user_id": 1,
  "event_type": "page_view",
  "page": "/home",
  "description": "User opened home page"
}
```

Пример ответа:

```json
{
  "status": "sent",
  "topic": "project-events-haggag",
  "event": {
    "event_id": "generated-uuid",
    "user_id": 1,
    "event_type": "page_view",
    "page": "/home",
    "description": "User opened home page",
    "created_at": "2026-05-14 12:00:00"
  }
}
```

### GET /events/latest

Получение последних обработанных событий из Redis.

Пример ответа:

```json
{
  "count": 3,
  "events": [
    {
      "event_id": "generated-uuid",
      "user_id": 1,
      "event_type": "page_view",
      "page": "/home",
      "description": "User opened home page",
      "created_at": "2026-05-14 12:00:00"
    }
  ]
}
```

### GET /stats

Получение статистики событий из Redis.

Пример ответа:

```json
{
  "total_events": 3,
  "event_types": {
    "page_view": "1",
    "button_click": "1",
    "login": "1"
  }
}
```

### DELETE /cache/clear

Очистка данных Redis.

Пример ответа:

```json
{
  "status": "redis cache cleared"
}
```

## Пример тестирования через Swagger

1. Открыть Swagger:

```text
http://127.0.0.1:8000/docs
```

2. Выполнить `POST /events/send` с телом запроса:

```json
{
  "user_id": 1,
  "event_type": "page_view",
  "page": "/home",
  "description": "User opened home page"
}
```

3. Проверить терминал с `consumer.py`.

Ожидаемый вывод:

```text
Received event: {...}
Event saved to Redis
```

4. Выполнить `GET /events/latest`.

Должно появиться отправленное событие.

5. Выполнить `GET /stats`.

Должна появиться статистика по событиям.

## Пример тестирования через producer.py

Можно отправить тестовые события через Python producer:

```bash
python producer.py
```

После этого consumer должен получить события и сохранить их в Redis.

## Проверка Kafka через Kowl

Открыть Kowl:

```text
http://localhost:8080
```

Перейти:

# Kafka + Redis Event Processing System

## Описание проекта

Проект представляет собой систему потоковой обработки пользовательских событий с использованием Apache Kafka и Redis.

Система принимает события пользователей через API или через Python producer, отправляет их в Kafka-топик, после чего отдельный consumer читает сообщения из Kafka и сохраняет обработанные данные в Redis.

Redis используется для быстрого хранения последних событий и статистики. Kowl используется для визуального просмотра Kafka-топиков и сообщений.

## Тема проекта

**Система потоковой обработки пользовательских событий с использованием Kafka и Redis**

## Цель проекта

Разработать рабочий прототип системы, которая позволяет:

- отправлять пользовательские события в Kafka;
- обрабатывать события с помощью Python consumer;
- сохранять последние события в Redis;
- формировать простую статистику по событиям;
- просматривать сообщения через Kowl;
- получать данные через FastAPI.

## Задачи проекта

1. Спроектировать архитектуру системы с использованием Kafka и Redis.
2. Настроить Docker Compose для запуска Kafka, Zookeeper, Redis и Kowl.
3. Создать Kafka-топик для пользовательских событий.
4. Реализовать API на FastAPI для отправки событий в Kafka.
5. Реализовать consumer на Python для чтения событий из Kafka.
6. Реализовать сохранение последних событий и статистики в Redis.
7. Проверить работу системы через Swagger, Kowl и командную строку.

## Используемые технологии

- **Python** — основной язык разработки.
- **FastAPI** — создание API для отправки событий и получения данных.
- **Apache Kafka** — брокер сообщений для потоковой передачи событий.
- **Zookeeper** — координация работы Kafka.
- **Redis** — быстрое хранилище для последних событий и статистики.
- **Kowl** — веб-интерфейс для просмотра Kafka-топиков и сообщений.
- **Docker Compose** — запуск инфраструктуры проекта.
- **kafka-python** — библиотека Python для работы с Kafka.
- **redis-py** — библиотека Python для работы с Redis.

## Архитектура проекта

```text
Client / Swagger / producer.py
          ↓
      FastAPI API
          ↓
Kafka topic: project-events-haggag
          ↓
   Python consumer.py
          ↓
        Redis
          ↓
FastAPI endpoints: /events/latest, /stats```text
Topics → project-events-haggag → Messages
```

В этом разделе можно увидеть сообщения, отправленные в Kafka.

## Возможные проблемы

### Port is already allocated

Если появляется ошибка вида:

```text
port is already allocated
```

значит другой контейнер уже использует этот порт.

Нужно остановить старый compose-проект:

```bash
cd ~/kafka-compose
docker compose down
```

Затем вернуться в проект:

```bash
cd ~/kafka-redis-project-haggag
docker compose up -d
```

### Kafka or Kowl exited

Если Kowl запустился раньше Kafka и завершился:

```bash
docker compose up -d kowl
```

Если Kafka не запускается, проверить логи:

```bash
docker compose logs --tail=100 kafka
```

### Redis statistics are too high

Очистить Redis можно через API:

```text
DELETE /cache/clear
```

Или через терминал:

```bash
docker compose exec redis redis-cli FLUSHALL
```

## Скриншоты для защиты

Для защиты проекта рекомендуется приложить следующие скриншоты:

1. `docker compose ps` — запущенные контейнеры Kafka, Zookeeper, Redis и Kowl.
2. Swagger UI — список API endpoints.
3. `POST /events/send` — успешная отправка события.
4. Терминал `consumer.py` — получение события из Kafka.
5. `GET /events/latest` — последние события из Redis.
6. `GET /stats` — статистика из Redis.
7. Kowl — сообщения в топике `project-events-haggag`.
8. GitHub repository — загруженный проект.

## Вывод

В ходе проекта был реализован рабочий прототип системы потоковой обработки пользовательских событий.

Kafka используется для организации потоковой передачи сообщений.
Zookeeper используется для координации работы Kafka.
Redis используется для быстрого хранения последних событий и статистики.
FastAPI предоставляет API для отправки событий и получения результатов обработки.
Kowl используется для визуального контроля Kafka-топика и сообщений.

Проект демонстрирует применение изученных технологий Kafka и Redis в одной системе.
