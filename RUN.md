# RUN.md · Pipeline réassurance (Maroc)

## 1. Flux
```
Générateur (10 traités, Poisson-lognormal, 12 régions, 14 anomalies)
 → Kafka (claims_raw, treaties_ref) → Spark Structured Streaming (nettoyage/validation/dédup)
 → PostgreSQL staging → dbt (Airflow */5 min) → marts → API FastAPI → Dashboard React
```
1 tick = **1 jour simulé** toutes les 5 min (backfill 90 jours au démarrage).

## 2. Prérequis
Docker Desktop (≥ 6 Go RAM conseillés), ports libres : 8000, 8080, 5433, 29092. Internet au 1er lancement (connecteurs Maven, pip, images).

## 3. Démarrage rapide
```bash
chmod +x run.sh
./run.sh selftest      # (optionnel) teste le générateur hors Kafka
./run.sh up            # tout démarrer     | ./run.sh core : sans Airflow (RAM) | ./run.sh demo : tick 20 s
./run.sh logs spark    # attendre "batch 0: N msgs"
./run.sh check         # comptages par étape
./run.sh urls          # liens
```
Sans Airflow : `./run.sh dbt run && ./run.sh dbt test`, à relancer à la main.

## 4. Vérification étape par étape
| Étape | Commande | Attendu |
|---|---|---|
| 1-2 Génération/Kafka | `./run.sh logs generator` | 1 ligne `date \| N msgs \| CAT=…` par tick |
| 2 Messages | `./run.sh peek claims_raw 3` | JSON 15 champs + header `anomaly` |
| 3 Spark | `./run.sh logs spark` | `batch k: N msgs` toutes les 30 s |
| 5 Staging | `./run.sh check` | `claims_clean` > 0, `claims_rejected` > 0 |
| 4 dbt | `./run.sh dbt build` ou DAG `dbt_reinsurance` | modèles OK, tests PASS |
| KPIs | `./run.sh capacity` · `./run.sh dq` | capacité consommée, anomalies traitées |
| 6 Dashboard | http://localhost:8000 | KPIs, carte, séries |

## 5. Commandes shell
```bash
./run.sh ps | logs <svc> | restart <svc> | down | reset      # cycle de vie (reset = purge données)
./run.sh psql -c "select * from marts.mart_capacity"         # SQL
./run.sh dbt run --select fact_claims                        # dbt ciblé
docker compose --profile tools up -d pgadmin                 # pgAdmin http://localhost:5050 (admin@local.dev / admin)
PERIOD_SEC=10 BACKFILL_DAYS=15 docker compose up -d          # variables : période, backfill, TRIGGER_SEC
```

## 6. Dashboard (http://localhost:8000)
- Filtres croisés (type, structure, cédante, branche, région, traité, dates) → KPIs, séries, carte, tables.
- Cumul par traité : puces colorées = sélection d'un ou plusieurs traités ; Brut / Cédé.
- Carte : densité en vert (nombre ou montant) ; clic sur une région = filtre.
- Onglet **Capacités** : modalités, capacité de référence, consommation, S/P. Onglet **Qualité** : anomalies injectées vs corrigées/rejetées.
- Rafraîchissement auto 30 s.

## 7. Règles métier
- **Capacité de référence** : proportionnel = prime cédée × 65 % ; non-prop. = portée × (1 + reconstitutions).
- **Part cédée** (`marts.fact_claims.ceded_mad`) : QS/Surplus = brut × cession ; XoL = min(max(brut − priorité, 0), portée) ; Stop-loss/Agrégat = sur le cumul brut du traité ; non-prop. plafonné à la capacité.
- **Anomalies** (header Kafka `anomaly`) : corrigées (format, devise, région, dates, statut, lat/lon, `trt_07`) → `dq_flags` ; rejetées (montant nul, traité inconnu, retard > 24 h, outlier |z| > 3,5) → `staging.claims_rejected`.

## 8. Dépannage
| Symptôme | Cause / action |
|---|---|
| `spark` redémarre / `treaties_ref introuvable` | générateur pas prêt : `./run.sh restart spark` |
| Dashboard vide | dbt pas encore passé : `./run.sh dbt run` ; vérifier `./run.sh check` |
| `relation staging.dq_metrics n'existe pas` | ancien volume PG : `./run.sh reset` puis `./run.sh up` |
| Airflow : `dbt: command not found` | attendre l'install (~2 min) ; le DAG réessaie |
| Spark : erreur Kafka source / `Failed to find data source` | version Scala/Spark : voir ligne `Spark X / Scala Y` dans `./run.sh logs spark` |
| Port occupé | modifier le mapping dans `docker-compose.yml` |
| Repartir de zéro | `./run.sh reset && ./run.sh up` |

## 9. Structure
```
generator/ treaties.py claims.py producer.py   spark/ clean.py stream.py ref.py run.sh
sql/init_staging.sql   dbt/ models/{staging,marts} tests/   airflow/dags/dbt_reinsurance.py
api/main.py   dashboard/ index.html app.jsx ma-regions.geojson vendor/   run.sh   RUN.md
```
Carte : TopoJSON `morocco-map` (ODbL-1.0, © contributeurs OpenStreetMap), simplifiée. Données 100 % synthétiques.
