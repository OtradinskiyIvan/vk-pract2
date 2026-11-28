# Отчёт по практической №2

## 1. Вариант и задача

| Поле | Значение |
|---|---|
| ФИО (как в VK Education) |  Отрадинский Иван Дмитриевич |
| Тема | Вариант 1: История в справочнике (CDC → SCD → Lakehouse) |
| Состав решения | PostgreSQL 15 (WAL), Debezium Connect, Apache Kafka (KRaft), Python CDC Consumer (в целевом продакшене — Spark Structured Streaming), MinIO (S3) + формат Apache Iceberg, Trino |
| Данные, объем | Операционный справочник клиентов (`clients`: `client_id`, `full_name`, `city`, `updated_at`). Локальный стенд: тестовый поток событий (`INSERT` + `UPDATE` переезда клиента). Целевой объём: сотни тысяч записей справочника и тысячи изменений в сутки, хранение полной истории изменений за несколько лет (десятки ГБ в сжатом виде Parquet). |

## 2. Источники и способы сбора

Для реализации выбрана архитектура на базе **CDC (Change Data Capture)** и **SCD Type 2**, так как прямые регулярные `SELECT`-запросы к операционной PostgreSQL недопустимы (создают нагрузку на OLTP-базу и могут пропустить промежуточные изменения между выгрузками).

| Источник | Тип | Способ сбора |
|---|---|---|
| PostgreSQL (`shop_db.public.clients`) | CDC (поток изменений из WAL) | Чтение журнала предзаписи (Write-Ahead Log) через слот логической репликации (`wal_level=logical`, плагин `pgoutput`) коннектором Debezium с `REPLICA IDENTITY FULL` для фиксации состояния `before` и `after`. |
| Apache Kafka (топик `cdc_server.public.clients`) | Поток событий (Event Stream) | Подписка потребителя (`src/scd2_consumer.py`, в целевой схеме — Spark Structured Streaming) на топик Kafka для материализации версий строк SCD Type 2 и записи в Lakehouse. |

## 3. Архитектура (draw.io безальтернативно)

![Архитектура решения](drawio/architecture.drawio.png)

Исходник схемы приложен в репозиторий: `architecture.drawio`.

**Ключевые архитектурные обоснования:**
- **Почему SCD Type 2:** Бизнесу и бухгалтерии нужны точные срезы на любую дату в прошлом («кто был владельцем/где жил клиент на конкретную дату»). SCD Type 1 затирает историю, Type 3 хранит только одно предыдущее значение, а Type 6 избыточен. SCD Type 2 с полями `valid_from`, `valid_to`, `is_current` решает задачу нативным SQL-фильтром.
- **Почему микробатч (Spark Structured Streaming), а не чистый стриминг с задержкой в миллисекунды:** Для справочников и бухгалтерской отчётности задержка в 1–5 минут некритична, зато микробатч позволяет формировать оптимальные по размеру Parquet-файлы и избегать проблемы мелких файлов (*small files problem*).
- **Почему Lakehouse (MinIO + Apache Iceberg + Trino):** Обычные файлы Parquet в S3 неизменяемы, а для закрытия старой версии записи в SCD Type 2 (`UPDATE valid_to, is_current = false`) нужны ACID-транзакции и операция `MERGE INTO`. Это обеспечивает табличный формат Apache Iceberg поверх объектного хранилища MinIO.

## 4. Docker — что поднялось (честно)

Стенд разворачивался на ноутбуке с **8 ГБ ОЗУ** (Linux Mint 22.3). Чтобы система не ушла в swap и не зависла, в `docker-compose.yml` использована Kafka в режиме **KRaft** (без Zookeeper), выставлены лимиты памяти (`mem_limit`), а тяжёлые JVM-движки (Spark и Trino) оставлены на архитектурной схеме без запуска в контейнерах — логика SCD Type 2 и выгрузка в MinIO реализованы лёгким Python-потребителем (`src/scd2_consumer.py`).

| Блок | Статус | Комментарий |
|---|---|---|
| PostgreSQL 15 (`cdc_postgres`) | Реализовано | Поднят с параметром `wal_level=logical`, создана таблица `clients` с `REPLICA IDENTITY FULL`. |
| Apache Kafka (`cdc_kafka`) | Реализовано | Поднят в режиме KRaft (без Zookeeper) для экономии ОЗУ. |
| Debezium Connect (`cdc_debezium`) | Реализовано | Зарегистрирован коннектор `clients-connector`, события изменений успешно попадают в Kafka. |
| MinIO (`cdc_minio`) | Реализовано | Поднято S3-хранилище, создан бакет `lakehouse`, куда выгружен итоговый Parquet-файл. |
| Kafka UI (`cdc_kafka_ui`) | Реализовано | Поднят для визуального контроля топиков и статуса коннектора. |
| Python SCD2 Consumer (`src/scd2_consumer.py`) | Реализовано | Локальный обработчик, читающий Kafka, формирующий SCD Type 2 и сохраняющий `dim_clients_scd2.parquet` в MinIO. |
| Spark Structured Streaming / Iceberg Catalog / Trino | Нет (только на схеме) | Не поднимались в Docker из-за ограничения локальной машины в 8 ГБ ОЗУ. |

### Описание действий и вывод `docker ps`

1. Запуск инфраструктуры:
```bash
docker compose up -d
```

2. Проверка запущенных контейнеров (`docker ps`):
```text
CONTAINER ID   IMAGE                           COMMAND                  CREATED          STATUS                    PORTS                                                             NAMES
18839bfa579c   quay.io/debezium/connect:2.6    "/docker-entrypoint.…"   23 seconds ago   Up 9 seconds              8778/tcp, 0.0.0.0:8083->8083/tcp, [::]:8083->8083/tcp, 9092/tcp   cdc_debezium
bd43e6d0556d   provectuslabs/kafka-ui:latest   "/bin/sh -c 'java --…"   23 seconds ago   Up 9 seconds              0.0.0.0:8080->8080/tcp, [::]:8080->8080/tcp                       cdc_kafka_ui
6f207957f6f5   postgres:15-alpine              "docker-entrypoint.s…"   23 seconds ago   Up 22 seconds (healthy)   0.0.0.0:5432->5432/tcp, [::]:5432->5432/tcp                       cdc_postgres
f145e43e53e4   confluentinc/cp-kafka:7.6.1     "/etc/confluent/dock…"   23 seconds ago   Up 22 seconds (healthy)   0.0.0.0:9092->9092/tcp, [::]:9092->9092/tcp                       cdc_kafka
27cc7a191817   minio/minio:latest              "/usr/bin/docker-ent…"   23 seconds ago   Up 22 seconds             0.0.0.0:9000-9001->9000-9001/tcp, [::]:9000-9001->9000-9001/tcp   cdc_minio
```

3. Создание таблицы в PostgreSQL, регистрация коннектора Debezium, обновление города клиента (`Москва` → `Санкт-Петербург`) и запуск скрипта `python src/scd2_consumer.py`.

Результат работы пайплайна (материализованная история SCD Type 2 в `s3://lakehouse/dim_clients_scd2.parquet`):
```text
 client_id   full_name            city          valid_from            valid_to  is_current
         1 Иванов Иван          Москва 2026-11-28 09:46:55 2026-11-28 09:47:14       False
         1 Иванов Иван Санкт-Петербург 2026-11-28 09:47:14 9999-12-31 23:59:59        True
```

## 5. Описание

| Шаг | Для чего | Результат |
|---|---|---|
| 1. Запись изменений в PostgreSQL | Фиксация операций бизнеса (`INSERT`, `UPDATE`) в транзакционной базе и их запись в WAL-лог. | В таблице `clients` обновлена запись (`Москва` → `Санкт-Петербург`), событие зафиксировано в WAL. |
| 2. Захват изменений (Debezium) | Асинхронное чтение WAL-логов без выполнения тяжёлых `SELECT` на источнике. | Debezium сформировал CDC-события со структурой `before` / `after` и метаданными времени (`ts_ms`). |
| 3. Буферизация в Apache Kafka | Надёжная доставка и буферизация потока изменений между источником и обработчиком. | События сохранены в топике `cdc_server.public.clients` с сохранением порядка по ключу. |
| 4. Построение SCD Type 2 | Преобразование потока событий в историческую таблицу версий (закрытие старой строки и вставка новой). | Сформированы 2 версии записи по клиенту с интервалами действия (`valid_from`, `valid_to`, `is_current`). |
| 5. Сохранение в Lakehouse (MinIO / Iceberg) | Долгосрочное дешёвое хранение в колоночном формате с поддержкой транзакций и Time Travel. | Файл `dim_clients_scd2.parquet` записан в бакет `lakehouse` хранилища MinIO. |
| 6. Аналитические запросы (Trino) | Выполнение запросов бухгалтерии и аналитиков «на дату» без обращения к боевой PostgreSQL. | Быстрый поиск актуального состояния на любую дату фильтром `WHERE target_date BETWEEN valid_from AND valid_to`. |

## 6. Выводы

В ходе работы спроектирована и частично развёрнута в Docker архитектура захвата изменений (CDC) и исторического хранения (SCD Type 2) на базе Lakehouse. Использование связки `PostgreSQL WAL → Debezium → Kafka` полностью снимает аналитическую нагрузку с операционной базы данных и исключает потерю промежуточных изменений между выгрузками. Выбор SCD Type 2 и табличного формата Apache Iceberg поверх S3 (MinIO) позволяет удобно строить срезы данных на любую дату в прошлом с помощью `MERGE INTO` и Time Travel. Ограничение локального стенда в 8 ГБ ОЗУ наглядно показало необходимость балансировать между полноценным JVM-стеком (Spark, Trino) и лёгкими обработчиками при локальной разработке.
