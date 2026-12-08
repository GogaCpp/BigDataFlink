# BigDataFlink
Анализ больших данных - лабораторная работа №3 - Streaming processing с помощью Flink

Одним из самых популярных фреймворков для работы со streaming processing является Apache Flink. Apache Flink - мощный фреймворк, который предлагает широкий набор функциональности для простого написания streaming processing.

Что необходимо сделать? 

Необходимо реализовать потоковую обработку данных с помощью Flink, который читает топик Kafka, трансформирует данные в режиме streaming в модель звезда и пишет результат в PostgreSQL. Данные в Kafka-топиках хранятся в формате json. Данные в топик kafka нужно отправлять самостоятельно, эмулируя источник данных.

Какие данные отправляются в Kafka?
 - Каждое сообщение в Kafka-топике - это строчка из csv файлов, преобразованная в формат json.

Какие данные отправляются в PostgreSQL?
 - Трансформированные данные в модель данных звезда.

![Лабораторная работа №3](https://github.com/user-attachments/assets/d3c1544d-3fe6-4c15-b673-9aa5d27dbd76)


Алгоритм:

1. Клонируете к себе этот репозиторий.
2. Устанавливаете инструмент для работы с запросами SQL (рекомендую DBeaver).
3. Устанавливаете базу данных PostgreSQL (рекомендую установку через docker).
4. Устанавливаете Apache Flink (рекомендую установку через Docker).
5. Устанавливаете Apache Kafka (рекомендую установку через Docker).
6. Скачиваете файлы с исходными данными mock_data( * ).csv, где ( * ) номера файлов. Всего 10 файлов, каждый по 1000 строк.
7. Реализуете приложение, которое каждую строчку из исходных csv-файлов преобразует в json и отправляет в виде сообщения в Kafka-топик.
8. Реализуете приложение на Flink, которое читает Kafka-топик, преобразует данные в модель звезда и сохраняет в PostgreSQL в режиме streaming.
9. Проверяете конечные данные в PostgreSQL.
10. Отправляете работу на проверку лаборантам.

Что должно быть результатом работы?

1. Репозиторий, в котором есть исходные данные mock_data().csv, где () номера файлов. Всего 10 файлов, каждый по 1000 строк.
2. Файл docker-compose.yml с установкой PostgreSQL, Flink, Kafka и запуском приложения, которое из файлов mock_data(*).csv создает сообщения json в Kafka.
3. Инструкция, как запускать Flink-джобу и приложение для отправки данных в Kafka для проверки лабораторной работы.
4. Код Apache Flink для трансформации данных в режиме streaming.

---

## Как запустить

Требуется Docker + Docker Compose.

```bash
docker compose up --build
```

Что произойдёт:
1. Поднимутся PostgreSQL (схема создаётся из `postgres/init.sql`), Kafka (KRaft), Flink JobManager и TaskManager.
2. Сервис `flink-job` отправит в кластер PyFlink-джобу `flink/job/star_job.py` (streaming, читает топик `pet_sales`).
3. Сервис `producer` (`producer/producer.py`) прочитает все `исходные данные/MOCK_DATA*.csv` и отправит каждую строку как JSON-сообщение в топик `pet_sales` (10 000 сообщений).

Flink UI: http://localhost:8081. PostgreSQL: `localhost:5432`, БД `starschema`, пользователь/пароль `postgres`/`postgres`.

Проверка результата:
```bash
docker compose exec postgres psql -U postgres -d starschema -c "
  SELECT (SELECT count(*) FROM fact_sales) AS facts,
         (SELECT count(*) FROM dim_customer) AS customers,
         (SELECT count(*) FROM dim_seller) AS sellers,
         (SELECT count(*) FROM dim_product) AS products,
         (SELECT count(*) FROM dim_store) AS stores,
         (SELECT count(*) FROM dim_supplier) AS suppliers;"
```
Ожидается `fact_sales = 10000`.

Повторная отправка данных (джоба продолжает работать): `docker compose run --rm producer`. Запись идёт через upsert, дубликатов не будет.

## Модель данных (звезда)

- `fact_sales` — продажа (количество, сумма, ссылки на измерения, дата).
- `dim_customer` (вместе с данными питомца), `dim_seller`, `dim_product`, `dim_store`, `dim_supplier`.

Ключи измерений — MD5 от натуральных атрибутов (email, имя+категория+бренд и т.д.), вычисляются прямо в Flink, поэтому каждая запись обрабатывается независимо, а запись в PostgreSQL идёт в режиме upsert (JDBC sink с PRIMARY KEY). Ключ факта — MD5(имя файла + `id`), так как `id` повторяется в каждом CSV (producer добавляет в JSON поле `source_file`).
