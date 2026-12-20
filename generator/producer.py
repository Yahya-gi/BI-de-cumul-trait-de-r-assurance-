"""Producteur Kafka. 1 tick = 1 jour simulé, toutes les PERIOD_SEC (300 s = 5 min).
Au démarrage : backfill de BACKFILL_DAYS jours (rapide) pour alimenter les séries temporelles."""
import json, os, time
from datetime import date, timedelta
from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic
from .claims import cat_shock, inject, make_claims
from .treaties import TREATIES, public

BOOT = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
PERIOD = int(os.getenv("PERIOD_SEC", 300)); BACKFILL = int(os.getenv("BACKFILL_DAYS", 90))
T_CLAIMS, T_TREATIES = "claims_raw", "treaties_ref"

def send(p, topic, key, val, headers=None):
    p.produce(topic, key=key, value=json.dumps(val, ensure_ascii=False).encode(), headers=headers)
    p.poll(0)

def publish_treaties(p):
    for t in TREATIES: send(p, T_TREATIES, t["treaty_id"], public(t))  # référentiel (modalités, TIV, capacité)

def tick(p, day):
    """Génère + corrompt + publie les sinistres d'un jour simulé."""
    cat, n = cat_shock(), 0
    for t in TREATIES:
        for c in make_claims(t, day, cat):
            recs, tag = inject(c)
            for r in recs:
                send(p, T_CLAIMS, r["treaty_id"] or "NA", r, headers=[("anomaly", tag.encode())]); n += 1
    p.flush(); print(f"{day} | {n} msgs | CAT={cat}", flush=True)

def main():
    admin = AdminClient({"bootstrap.servers": BOOT})  # topics : 3 partitions pour les claims
    for f in admin.create_topics([NewTopic(T_CLAIMS, 3, 1), NewTopic(T_TREATIES, 1, 1)]).values():
        try: f.result()
        except Exception: pass  # déjà existant
    p = Producer({"bootstrap.servers": BOOT}); publish_treaties(p); p.flush()
    day = date.today() - timedelta(days=BACKFILL)
    for _ in range(BACKFILL): tick(p, day); day += timedelta(days=1)  # backfill
    i = 0
    while True:  # live : 1 jour simulé / période
        tick(p, day); day += timedelta(days=1); i += 1
        if i % 12 == 0: publish_treaties(p); p.flush()  # re-publie le référentiel (1×/h)
        time.sleep(PERIOD)

if __name__ == "__main__":
    main()
