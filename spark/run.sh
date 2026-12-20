#!/bin/bash
# Détecte versions Spark/Scala de l'image, charge les connecteurs Kafka + JDBC, lance le job.
set -e
OUT=$(spark-submit --version 2>&1)
V=$(echo "$OUT" | grep -oP 'version \K[0-9]+\.[0-9]+\.[0-9]+' | head -1)
S=$(echo "$OUT" | grep -oP 'Scala version \K[0-9]+\.[0-9]+' | head -1)
echo "Spark $V / Scala $S"
cd /app/spark
exec spark-submit --driver-memory 1g \
  --packages org.apache.spark:spark-sql-kafka-0-10_${S}:${V},org.postgresql:postgresql:42.7.4 stream.py
