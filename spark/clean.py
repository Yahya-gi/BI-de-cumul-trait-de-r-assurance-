"""Nettoyage / validation / uniformisation (DataFrame pur, testable hors streaming).
Principe : on CORRIGE ce qui est récupérable (flag dans dq_flags), on REJETTE le reste (reject_reason)."""
from pyspark.sql import Window, functions as F
from ref import REGIONS

FX = {"MAD": 1.0, "EUR": 10.8, "USD": 9.9}
CCY = {"mad": "MAD", "dh": "MAD", "dhs": "MAD", "eur": "EUR", "€": "EUR", "usd": "USD", "$": "USD"}
STATUS = {"open": "open", "ouvert": "open", "closed": "closed", "clos": "closed", "ferme": "closed",
          "reopened": "reopened", "rouvert": "reopened"}
Z_MAX, MIN_B, MIN_H = 3.5, 20, 30   # outlier : |z| du log-montant ; effectifs min (batch / historique PG)

def _map(d):  # dict Python -> MapType Spark (lookup sans UDF)
    return F.create_map(*[F.lit(x) for kv in d.items() for x in kv])

def norm(c):  # clé de jointure : minuscules, sans accents ni ponctuation
    return F.regexp_replace(F.translate(F.lower(F.trim(c)), "àâäçéèêëîïôöùûüœ", "aaaceeeeiioouuuo"), r"[^a-z0-9]", "")

def pdate(c):  # 3 formats de date acceptés (ANSI off => null si échec)
    return F.coalesce(*[F.to_date(c, f) for f in ("yyyy-MM-dd", "dd/MM/yyyy", "dd-MM-yyyy")])

def transform(df, treaties, hist=None, late_hours=24):
    """df : champs bruts (string) + payload, anomaly, event_ts_t · treaties : référentiel · hist : stats PG (t_key,h_mu,h_sd,h_n)."""
    sp = df.sparkSession
    T = F.broadcast(treaties.select(F.col("treaty_id").alias("t_key"), F.col("cedant").alias("t_cedant"), F.col("line_of_business").alias("t_lob")))
    R = F.broadcast(sp.createDataFrame(REGIONS, "r_name string, r_city string, r_lat double, r_lon double").withColumn("r_key", norm(F.col("r_name"))))

    lat, lon = F.col("latitude").cast("double"), F.col("longitude").cast("double")
    in_ma = lambda a, b: F.coalesce(a.between(20.5, 36.5) & b.between(-17.5, -0.9), F.lit(False))  # (lat,lon) plausibles Maroc
    ok, swp = in_ma(lat, lon), in_ma(lon, lat)                       # swp = lat/lon inversés
    ld, rd = pdate("loss_date"), pdate("report_date"); sw = ld > rd  # sw = dates inversées
    amt = F.regexp_replace(F.regexp_replace("amount", r"[^0-9,.\-]", ""), ",", ".").cast("double")  # "1 234,50 MAD" -> 1234.50

    # 1) Standardisation + jointures référentiels (broadcast)
    d = (df.withColumn("t_key", F.upper(F.regexp_replace(F.trim("treaty_id"), "_", "-")))   # trt_07 -> TRT-07
         .withColumn("r_key", norm(F.col("region")))
         .join(T, "t_key", "left").join(R, "r_key", "left")
         .withColumn("amount_orig", amt)
         .withColumn("ccy", _map(CCY)[F.lower(F.trim("currency"))])
         .withColumn("status_n", F.coalesce(_map(STATUS)[norm(F.col("status"))], F.lit("unknown")))
         .withColumn("lat_f", F.when(ok, lat).when(swp, lon).otherwise(F.col("r_lat")))   # sinon centroïde de région
         .withColumn("lon_f", F.when(ok, lon).when(swp, lat).otherwise(F.col("r_lon")))
         .withColumn("loss_f", F.when(sw, rd).otherwise(ld)).withColumn("rep_f", F.when(sw, ld).otherwise(rd))
         .withColumn("amount_mad", F.abs("amount_orig") * _map(FX)[F.col("ccy")]))

    # 2) Traçabilité : corrections appliquées
    fl = lambda cond, n: F.when(cond, F.lit(n))
    iso = r"^\d{4}-\d{2}-\d{2}$"
    d = d.withColumn("dq_flags", F.concat_ws(",",
        fl(F.col("amount").isNotNull() & ~F.col("amount").rlike(r"^-?\d+(\.\d+)?$"), "amount_parsed"),
        fl(F.col("amount_orig") < 0, "neg_abs"), fl(F.col("currency") != F.col("ccy"), "ccy_alias"),
        fl(~F.col("loss_date").rlike(iso) | ~F.col("report_date").rlike(iso), "date_parsed"), fl(sw, "date_swapped"),
        fl(F.col("region") != F.col("r_name"), "region_norm"), fl(F.col("treaty_id") != F.col("t_key"), "treaty_norm"),
        fl(F.col("cedant") != F.col("t_cedant"), "cedant_norm"), fl(F.col("status") != F.col("status_n"), "status_norm"),
        fl(~ok & swp, "geo_swapped"), fl(~ok & ~swp, "geo_centroid")))

    # 3) Rejets : 1er motif rencontré (quarantaine)
    late = F.col("event_ts_t") < F.current_timestamp() - F.expr(f"INTERVAL {late_hours} HOURS")
    d = d.withColumn("reject_reason", F.coalesce(
        F.when(F.col("claim_id").isNull(), "invalid_json"), F.when(F.col("t_cedant").isNull(), "unknown_treaty"),
        F.when(F.col("amount_orig").isNull() | (F.col("amount_orig") == 0), "bad_amount"),
        F.when(F.col("ccy").isNull(), "invalid_currency"), F.when(F.col("loss_f").isNull() | F.col("rep_f").isNull(), "invalid_dates"),
        F.when(F.col("r_name").isNull(), "unknown_region"), F.when(late, "late_arrival")))

    # 4) Outliers : z-score du log-montant par traité (stats du batch si n>=20, sinon historique PG)
    w = Window.partitionBy("t_key")
    d = (d.withColumn("lg", F.when(F.col("reject_reason").isNull(), F.log("amount_mad")))
         .withColumn("b_n", F.count("lg").over(w)).withColumn("b_mu", F.avg("lg").over(w)).withColumn("b_sd", F.stddev("lg").over(w)))
    d = d.join(F.broadcast(hist), "t_key", "left") if hist is not None else d.select(
        "*", F.lit(None).cast("double").alias("h_mu"), F.lit(None).cast("double").alias("h_sd"), F.lit(0).alias("h_n"))
    ub = F.col("b_n") >= MIN_B
    mu, sd = F.when(ub, F.col("b_mu")).otherwise(F.col("h_mu")), F.when(ub, F.col("b_sd")).when(F.col("h_n") >= MIN_H, F.col("h_sd"))
    return d.withColumn("reject_reason", F.coalesce("reject_reason", F.when(F.abs((F.col("lg") - mu) / sd) > Z_MAX, "outlier_review")))

def to_clean(d):
    """Colonnes de staging.claims_clean (lignes valides)."""
    return d.filter("reject_reason IS NULL").select(
        "claim_id", F.col("t_key").alias("treaty_id"), F.col("t_cedant").alias("cedant"), F.col("t_lob").alias("line_of_business"),
        F.col("r_name").alias("region"), F.col("r_city").alias("city"), F.col("lat_f").alias("latitude"), F.col("lon_f").alias("longitude"),
        F.abs("amount_orig").alias("amount_orig"), F.col("ccy").alias("currency"), "amount_mad",
        F.col("loss_f").alias("loss_date"), F.col("rep_f").alias("report_date"), F.col("status_n").alias("status"),
        F.lower(F.trim("peril")).alias("peril"), F.col("event_ts_t").alias("event_ts"), "dq_flags")

def to_rejected(d):
    return d.filter("reject_reason IS NOT NULL").select("payload", "reject_reason", F.col("anomaly").alias("anomaly_header"))
