"""
Генератор IoT-событий «как в жизни»:
  - дубли (устройство/сеть повторно отправили то же событие);
  - вразнобой (события перемешиваются в небольшом буфере);
  - поздние (event_time на 15–45 минут в прошлом относительно момента отправки);
  - битые сообщения (не JSON / нет обязательных полей).

event_id = <device_id>-<seq>, seq у каждого устройства идёт 1,2,3...
Поэтому «нет потерь» проверяется по отсутствию дыр в seq, а «нет дублей» — по уникальности event_id.
По завершении печатает сводку: с ней сверяется результат в PostgreSQL.
"""
import json
import os
import random
import time
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer

BOOT = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "iot.events")
DEVICES = int(os.getenv("DEVICES", "20"))
TOTAL = int(os.getenv("TOTAL", "5000"))  # уникальных валидных событий
RATE = float(os.getenv("RATE", "200"))  # событий/сек
DUP_PROB = float(os.getenv("DUP_PROB", "0.10"))
LATE_PROB = float(os.getenv("LATE_PROB", "0.05"))
BAD_COUNT = int(os.getenv("BAD_COUNT", "5"))
SHUFFLE_BUF = 20
METRICS = ["temperature", "humidity", "pressure"]


def fmt(dt: datetime) -> str:
    return dt.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


producer = KafkaProducer(
    bootstrap_servers=BOOT,
    acks="all",
    retries=10,
    linger_ms=20,
    key_serializer=lambda k: k.encode(),
    value_serializer=lambda v: v if isinstance(v, bytes) else json.dumps(v).encode(),
)

seq = {f"dev-{i:03d}": 0 for i in range(DEVICES)}
devices = list(seq)
stats = {"unique_valid": 0, "duplicates_sent": 0, "late_events": 0, "bad_sent": 0, "total_messages": 0}
buffer, dup_pending = [], []
bad_positions = set(random.sample(range(TOTAL), min(BAD_COUNT, TOTAL)))


def send(key, value):
    producer.send(TOPIC, key=key, value=value)
    stats["total_messages"] += 1


def flush_buffer():
    global buffer, dup_pending
    batch = buffer + dup_pending  # дубли уезжают позже оригиналов
    buffer, dup_pending = [], []
    random.shuffle(batch)  # вразнобой
    for key, value in batch:
        send(key, value)


for i in range(TOTAL):
    dev = random.choice(devices)
    seq[dev] += 1
    now = datetime.now(timezone.utc)
    if random.random() < LATE_PROB:
        event_time = now - timedelta(minutes=random.uniform(15, 45))
        stats["late_events"] += 1
    else:
        event_time = now - timedelta(seconds=random.uniform(0, 2))

    event = {
        "event_id": f"{dev}-{seq[dev]}",
        "device_id": dev,
        "metric": METRICS[int(dev[-3:]) % len(METRICS)],
        "value": round(random.gauss(50, 10), 3),
        "seq": seq[dev],
        "event_time": fmt(event_time),
    }
    buffer.append((dev, event))
    stats["unique_valid"] += 1

    if random.random() < DUP_PROB:
        dup_pending.append((dev, event))
        stats["duplicates_sent"] += 1

    if i in bad_positions:
        bad_value = random.choice([b"not-a-json{{", json.dumps({"device_id": dev, "value": 1.0}).encode()])
        send(dev, bad_value)
        stats["bad_sent"] += 1

    if len(buffer) >= SHUFFLE_BUF:
        flush_buffer()
    time.sleep(1.0 / RATE)

flush_buffer()
producer.flush()
print("PRODUCER SUMMARY:", json.dumps(stats, ensure_ascii=False))
print(f"Ожидаем в PostgreSQL events: {stats['unique_valid']} строк, 0 дублей, 0 дыр в seq")
