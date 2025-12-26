# ETL Airflow → ClickHouse

## Генерация данных
CSV сгенерированы вручную:
- дубликаты event_id
- пустые event_ts
- строковые amount
- события без пользователей

## Запуск
docker-compose up -d

Airflow UI:
http://localhost:8080

## DAG
etl_clickhouse_dm

## Идемпотентность
- stg: ReplacingMergeTree(updated_at)
- dm: DELETE + INSERT по дате {{ ds }}

## Проверка витрины
SELECT * FROM dm.daily_merchant ORDER BY date;
