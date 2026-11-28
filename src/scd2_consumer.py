import json
from datetime import datetime, timezone
import pandas as pd
import s3fs
from kafka import KafkaConsumer

# 1. Читаем все события из топика Kafka
consumer = KafkaConsumer(
    'cdc_server.public.clients',
    bootstrap_servers=['localhost:9092'],
    auto_offset_reset='earliest',
    enable_auto_commit=False,
    consumer_timeout_ms=3000,
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

scd2_rows = []

for msg in consumer:
    payload = msg.value.get('payload', {})
    op = payload.get('op')
    ts_ms = payload.get('ts_ms')
    event_time = datetime.fromtimestamp(ts_ms / 1000.0, tz=timezone.utc).strftime('%Y-%m-%d %H:%M:%S')

    if op in ('r', 'c'):  # Первичная загрузка (snapshot) или INSERT
        after = payload['after']
        scd2_rows.append({
            'client_id': after['client_id'],
            'full_name': after['full_name'],
            'city': after['city'],
            'valid_from': event_time,
            'valid_to': '9999-12-31 23:59:59',
            'is_current': True
        })
    elif op == 'u':  # UPDATE — закрываем старую версию и открываем новую
        after = payload['after']
        for row in scd2_rows:
            if row['client_id'] == after['client_id'] and row['is_current']:
                row['valid_to'] = event_time
                row['is_current'] = False
        scd2_rows.append({
            'client_id': after['client_id'],
            'full_name': after['full_name'],
            'city': after['city'],
            'valid_from': event_time,
            'valid_to': '9999-12-31 23:59:59',
            'is_current': True
        })

df = pd.DataFrame(scd2_rows)
print("=== Итоговая таблица SCD Type 2 ===")
print(df.to_string(index=False))

# 2. Сохраняем в MinIO (S3 Lakehouse) в формате Parquet
fs = s3fs.S3FileSystem(
    key='admin',
    secret='password123',
    client_kwargs={'endpoint_url': 'http://localhost:9000'}
)

if not fs.exists('lakehouse'):
    fs.mkdir('lakehouse')

with fs.open('lakehouse/dim_clients_scd2.parquet', 'wb') as f:
    df.to_parquet(f, index=False)

print("\nФайл успешно сохранён в MinIO: s3://lakehouse/dim_clients_scd2.parquet")
