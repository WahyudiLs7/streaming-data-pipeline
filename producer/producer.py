import json
import random
import time
from datetime import datetime, timedelta, timezone
 
from confluent_kafka import Producer
 
BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "transactions"
 
VALID_SOURCES = ["mobile", "web", "pos"]
USER_IDS = [f"U{1000 + i}" for i in range(20)]
 
producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
 
 
def delivery_report(err, msg):
    if err is not None:
        print(f"[GAGAL KIRIM] {err}")
    else:
        print(
            f"[TERKIRIM] partition={msg.partition()} offset={msg.offset()} "
            f"value={msg.value().decode('utf-8')}"
        )
 
 
def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
 
 
def make_normal_event() -> dict:
    return {
        "user_id": random.choice(USER_IDS),
        "amount": round(random.uniform(10_000, 500_000), 2),
        "timestamp": now_iso(),
        "source": random.choice(VALID_SOURCES),
    }
 
 
def make_invalid_negative_amount() -> dict:
    event = make_normal_event()
    event["amount"] = -random.randint(1_000, 50_000)
    return event
 
 
def make_invalid_huge_amount() -> dict:
    event = make_normal_event()
    event["amount"] = random.randint(20_000_000, 50_000_000)
    return event
 
 
def make_invalid_timestamp() -> dict:
    event = make_normal_event()
    event["timestamp"] = "not-a-valid-timestamp"
    return event
 
 
def make_invalid_source() -> dict:
    event = make_normal_event()
    event["source"] = random.choice(["desktop", "iot-device", "unknown"])
    return event
 
 
def make_late_event(minutes_late: int) -> dict:
    event = make_normal_event()
    late_ts = datetime.now(timezone.utc) - timedelta(minutes=minutes_late)
    event["timestamp"] = late_ts.strftime("%Y-%m-%dT%H:%M:%SZ")
    return event
 
 
def build_event_plan() -> list:
    """
    Susun urutan event yang akan dikirim. Dibuat eksplisit (bukan
    murni random) supaya kita YAKIN memenuhi ketentuan minimal:
    - minimal 3 event invalid
    - minimal 3 late event
    - minimal 1 duplicate event
    """
    plan = ["normal"] * 6
    plan += [
        "invalid_negative_amount",
        "invalid_huge_amount",
        "invalid_timestamp",
        "invalid_source",
    ]
    plan += ["late_4min", "late_5min", "late_10min"]
    plan += ["duplicate"]
    plan += ["normal"] * 6
    random.shuffle(plan)
    return plan
 
 
def send(event: dict):
    producer.produce(
        TOPIC,
        key=event["user_id"],
        value=json.dumps(event),
        callback=delivery_report,
    )
    producer.poll(0)
 
 
def main():
    plan = build_event_plan()
    last_normal_event = None
 
    print(f"Mengirim {len(plan)} event ke topic '{TOPIC}' di {BOOTSTRAP_SERVERS}\n")
 
    for i, kind in enumerate(plan, start=1):
        if kind == "normal":
            event = make_normal_event()
            last_normal_event = event
        elif kind == "invalid_negative_amount":
            event = make_invalid_negative_amount()
        elif kind == "invalid_huge_amount":
            event = make_invalid_huge_amount()
        elif kind == "invalid_timestamp":
            event = make_invalid_timestamp()
        elif kind == "invalid_source":
            event = make_invalid_source()
        elif kind in ("late_4min", "late_5min", "late_10min"):
            minutes = int(kind.split("_")[1].replace("min", ""))
            event = make_late_event(minutes)
        elif kind == "duplicate":
            event = dict(last_normal_event) if last_normal_event else make_normal_event()
        else:
            event = make_normal_event()
 
        print(f"[{i}/{len(plan)}] jenis={kind}")
        send(event)
        time.sleep(random.uniform(1, 2))
 
    producer.flush()
    print("\nSelesai. Semua event sudah terkirim.")
 
 
if __name__ == "__main__":
    main()