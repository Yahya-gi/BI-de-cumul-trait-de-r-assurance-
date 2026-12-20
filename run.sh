#!/usr/bin/env bash
# Pilotage du projet : ./run.sh <commande>   (./run.sh help)
set -euo pipefail
cd "$(dirname "$0")"
DC="docker compose"
PSQL="$DC exec -T postgres psql -U reinsurance -d claims_db"

case "${1:-help}" in
  up)       $DC up -d ;;                                        # tout démarrer
  core)     $DC up -d kafka postgres generator spark api ;;     # sans Airflow (économise la RAM) ; dbt via ./run.sh dbt run
  demo)     PERIOD_SEC=20 BACKFILL_DAYS=30 $DC up -d ;;         # tick toutes les 20 s au lieu de 5 min
  down)     $DC down ;;                                         # arrêt (données conservées)
  reset)    $DC down -v ;;                                      # arrêt + purge des volumes (repart de zéro)
  ps)       $DC ps ;;
  logs)     $DC logs -f --tail=50 "${2:-spark}" ;;              # ex: ./run.sh logs generator
  restart)  $DC restart "${2:-spark}" ;;
  dbt)      $DC run --rm dbt "${@:2}" ;;                        # ex: ./run.sh dbt run | dbt test | dbt build
  psql)     $DC exec postgres psql -U reinsurance -d claims_db "${@:2}" ;;
  peek)     $DC exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:9092 \
              --topic "${2:-claims_raw}" --from-beginning --max-messages "${3:-5}" --property print.headers=true ;;
  selftest) $DC run --rm --no-deps generator bash -c "pip install -q -r requirements.txt && python -m generator.claims" ;;
  check)    # contrôle de bout en bout : comptages à chaque étape
    $PSQL -c "select 'treaties' as t, count(*) from staging.treaties union all select 'claims_clean', count(*) from staging.claims_clean union all select 'claims_rejected', count(*) from staging.claims_rejected"
    $PSQL -c "select 'fact_claims' as t, count(*) from marts.fact_claims union all select 'dim_treaty', count(*) from marts.dim_treaty" 2>/dev/null || echo "marts absents : lancer ./run.sh dbt run (ou attendre le DAG Airflow)" ;;
  dq)       $PSQL -c "select * from marts.mart_dq order by kind, n desc" ;;
  capacity) $PSQL -c "select treaty_id, structure, reference_capacity, round(ceded_mad) ceded, capacity_used_pct, loss_ratio_pct from marts.mart_capacity order by 1" ;;
  urls)     printf "Dashboard : http://localhost:8000\nAPI docs  : http://localhost:8000/docs\nAirflow   : http://localhost:8080\nPostgres  : localhost:5433 (reinsurance/reinsurance, db claims_db)\nKafka     : localhost:29092\n" ;;
  *)        sed -n '2p' "$0"; grep -E '^  [a-z]+\)' "$0" | sed -E 's/\).*#/ -/;s/\)\s+.*$//' ;;
esac
