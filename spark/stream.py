"""Spark Structured Streaming : Kafka -> nettoyage/validation -> PostgreSQL (staging).
Concepts : schema-on-read permissif · headers Kafka · watermark + état (dropDuplicatesWithinWatermark)
· broadcast joins · window functions · foreachBatch (multi-sinks idempotent) · checkpoint."""
import os, time
from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import StringType, StructField, StructType
from clean import FX, to_clean, to_rejected, transform

BOOT = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
PG_URL = "jdbc:postgresql://postgres:5432/claims_db?stringtype=unspecified"  # unspecified : text -> jsonb ok
PG = {"user": "reinsurance", "password": "reinsurance", "driver": "org.postgresql.Driver"}
TRIGGER, LATE_H = os.getenv("TRIGGER_SEC", "30") + " seconds", int(os.getenv("LATE_HOURS", 24))
CKPT = "/home/jovyan/work/ckpt/claims"

spark = (SparkSession.builder.appName("claims_stream")
         .config("spark.sql.ansi.enabled", "false")                  # parse tolérant : échec -> null (pas d'exception)
         .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
         .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "4").getOrCreate())
spark.sparkContext.setLogLevel("WARN")

def pg_exec(sql):
    """DDL/DML via le driver JDBC de la JVM (pas de psycopg2)."""
    jvm = spark.sparkContext._jvm; p = jvm.java.util.Properties()
    p.setProperty("user", PG["user"]); p.setProperty("password", PG["password"])
    c = jvm.org.postgresql.Driver().connect(PG_URL, p)
    try: c.createStatement().execute(sql)
    finally: c.close()

# ---------- 1) Référentiel traités : lecture batch du topic -> PG + DataFrame broadcast ----------
TREATY_DDL = ("treaty_id string, name string, cover_type string, structure string, line_of_business string, cedant string, "
              "currency string, total_insured_value double, cession_pct double, retention double, layer_limit double, "
              "reinstatements int, premium double, reference_capacity double, inception_date string, expiry_date string")

def load_treaties():
    for _ in range(36):  # attend que le producteur ait publié (3 min max)
        try:
            raw = (spark.read.format("kafka").option("kafka.bootstrap.servers", BOOT).option("subscribe", "treaties_ref")
                   .option("startingOffsets", "earliest").option("endingOffsets", "latest").load())
            if raw.limit(1).count(): break
        except Exception: pass
        time.sleep(5)
    else: raise RuntimeError("topic treaties_ref introuvable")
    w = Window.partitionBy("treaty_id").orderBy(F.col("timestamp").desc())  # dernière version par traité
    t = (raw.select(F.from_json(F.col("value").cast("string"), TREATY_DDL).alias("v"), "timestamp").select("v.*", "timestamp")
         .withColumn("rn", F.row_number().over(w)).filter("rn = 1").drop("rn", "timestamp")
         .withColumn("inception_date", F.to_date("inception_date")).withColumn("expiry_date", F.to_date("expiry_date")))
    t.write.jdbc(PG_URL, "staging.treaties", "overwrite", {**PG, "truncate": "true"})
    return t.cache()

# ---------- 2) Source claims_raw : tout en string (schema-on-read) + header `anomaly` ----------
FIELDS = ["claim_id", "treaty_id", "cedant", "line_of_business", "region", "city", "latitude", "longitude",
          "amount", "currency", "loss_date", "report_date", "status", "peril", "event_ts"]
SCHEMA = StructType([StructField(f, StringType()) for f in FIELDS])

def build_stream():
    src = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", BOOT).option("subscribe", "claims_raw")
           .option("startingOffsets", "earliest").option("includeHeaders", "true").option("failOnDataLoss", "false")
           .option("maxOffsetsPerTrigger", os.getenv("MAX_OFFSETS", "20000")).load())   # back-pressure
    p = (src.select(F.col("value").cast("string").alias("payload"), F.col("timestamp").alias("kafka_ts"),
                    F.expr("cast(filter(headers, h -> h.key = 'anomaly')[0].value as string)").alias("anomaly"))
         .withColumn("j", F.from_json("payload", SCHEMA)).select("payload", "anomaly", "kafka_ts", "j.*")
         .withColumn("event_ts_t", F.coalesce(F.to_timestamp("event_ts"), F.col("kafka_ts")))
         .withColumn("dedup_key", F.coalesce("claim_id", F.expr("uuid()"))))              # JSON invalide : pas de collapse
    # Déduplication avec ÉTAT borné : 7 j de watermark (garde les retardataires pour les mettre en quarantaine)
    return p.withWatermark("event_ts_t", "7 days").dropDuplicatesWithinWatermark(["dedup_key"])

# ---------- 3) foreachBatch : transform + écritures idempotentes ----------
COLS = ("claim_id,treaty_id,cedant,line_of_business,region,city,latitude,longitude,amount_orig,currency,amount_mad,"
        "loss_date,report_date,status,peril,event_ts,dq_flags")

def process(batch, batch_id):
    if batch.isEmpty(): return
    treaties = TREATIES
    hist = spark.read.jdbc(PG_URL, "(SELECT treaty_id AS t_key, AVG(LN(amount_mad)) h_mu, STDDEV(LN(amount_mad)) h_sd, "
                           "COUNT(*) h_n FROM staging.claims_clean WHERE amount_mad > 0 GROUP BY 1) h", properties=PG)
    d = transform(batch, treaties, hist, LATE_H).cache()
    # clean -> table tmp -> INSERT ... ON CONFLICT DO NOTHING (rejeu / redémarrage sans doublons)
    to_clean(d).write.jdbc(PG_URL, "staging._tmp_claims", "overwrite", {**PG, "truncate": "true"})
    pg_exec(f"INSERT INTO staging.claims_clean ({COLS}) SELECT {COLS} FROM staging._tmp_claims ON CONFLICT (claim_id) DO NOTHING")
    to_rejected(d).write.jdbc(PG_URL, "staging.claims_rejected", "append", PG)           # quarantaine
    # métriques qualité par type d'anomalie injectée (vérité terrain = header Kafka)
    (d.groupBy(F.coalesce("anomaly", F.lit("none")).alias("anomaly"))
      .agg(F.count("*").alias("n_msgs"), F.sum(F.col("reject_reason").isNotNull().cast("int")).alias("n_rejected"),
           F.sum(((F.col("dq_flags") != "") & F.col("reject_reason").isNull()).cast("int")).alias("n_fixed"))
      .withColumn("batch_id", F.lit(batch_id)).write.jdbc(PG_URL, "staging.dq_metrics", "append", PG))
    print(f"batch {batch_id}: {d.count()} msgs", flush=True); d.unpersist()

if __name__ == "__main__":
    pg_exec("CREATE TABLE IF NOT EXISTS staging.dq_metrics (batch_id BIGINT, anomaly TEXT, n_msgs INT, n_rejected INT, "
            "n_fixed INT, ts TIMESTAMP DEFAULT now())")
    TREATIES = load_treaties()
    (build_stream().writeStream.foreachBatch(process).option("checkpointLocation", CKPT)
     .trigger(processingTime=TRIGGER).start().awaitTermination())
