"""API FastAPI : filtres croisés -> KPIs, séries, carte, capacités, qualité. Lit marts.* (dbt). Sert aussi le dashboard."""
import os
from typing import List, Optional
import psycopg2, psycopg2.extras
from fastapi import Depends, FastAPI, HTTPException, Query
from fastapi.staticfiles import StaticFiles

DSN = os.getenv("PG_DSN", "host=postgres dbname=claims_db user=reinsurance password=reinsurance")
app = FastAPI(title="Reinsurance API")
FACT = "marts.fact_claims"
BY = {"structure", "cedant", "line_of_business", "peril", "status", "cover_type"}  # whitelist (anti-injection)

def q(sql, args=()):
    """Exécute une requête -> liste de dict. Retourne [] si les marts n'existent pas encore (avant 1er dbt run)."""
    c = psycopg2.connect(DSN)
    try:
        with c.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(sql, args); return cur.fetchall()
    except psycopg2.errors.UndefinedTable: return []
    finally: c.close()

def flt(cover_type: List[str] = Query([]), structure: List[str] = Query([]), cedant: List[str] = Query([]),
        lob: List[str] = Query([]), region: List[str] = Query([]), treaty: List[str] = Query([]),
        date_from: Optional[str] = None, date_to: Optional[str] = None):
    """Filtres communs -> WHERE paramétré. `w/a` sur les faits ; `wt/at` sur la dimension traité (sans région/date)."""
    tl = [("cover_type", cover_type), ("structure", structure), ("cedant", cedant), ("line_of_business", lob), ("treaty_id", treaty)]
    cl = [f"{c} = ANY(%s)" for c, v in tl + [("region", region)] if v]; a = [v for c, v in tl + [("region", region)] if v]
    if date_from: cl.append("loss_date >= %s"); a.append(date_from)
    if date_to: cl.append("loss_date <= %s"); a.append(date_to)
    return dict(w=" AND ".join(cl) or "true", a=a, wt=" AND ".join(f"t.{c} = ANY(%s)" for c, v in tl if v) or "true",
                at=[v for c, v in tl if v])

@app.get("/api/filters")
def filters():
    d = lambda col, tab="marts.dim_treaty": [r["v"] for r in q(f"SELECT DISTINCT {col} AS v FROM {tab} ORDER BY 1")]
    return dict(cover_type=d("cover_type"), structure=d("structure"), cedant=d("cedant"), lob=d("line_of_business"),
                region=d("region", FACT), treaties=q("SELECT treaty_id AS id, treaty_id || ' · ' || treaty_name AS name FROM marts.dim_treaty ORDER BY 1"),
                dates=(q(f"SELECT min(loss_date)::text AS mn, max(loss_date)::text AS mx FROM {FACT}") or [{}])[0])

@app.get("/api/kpis")
def kpis(f=Depends(flt)):
    return q(f"""SELECT count(*)::int AS claims, coalesce(sum(gross_mad),0)::float8 AS gross, coalesce(sum(ceded_mad),0)::float8 AS ceded,
                 coalesce(avg(gross_mad),0)::float8 AS avg_sev, coalesce(max(gross_mad),0)::float8 AS max_claim FROM {FACT} WHERE {f['w']}""", f["a"])[0]

@app.get("/api/timeseries")
def timeseries(f=Depends(flt)):
    """Cumul par date et par traité (window function) -> le front fait le forward-fill."""
    return q(f"""WITH d AS (SELECT loss_date AS d, treaty_id, sum(gross_mad) AS g, sum(ceded_mad) AS c FROM {FACT} WHERE {f['w']} GROUP BY 1,2)
                 SELECT d::text AS date, treaty_id, sum(g) OVER w::float8 AS gross, sum(c) OVER w::float8 AS ceded
                 FROM d WINDOW w AS (PARTITION BY treaty_id ORDER BY d) ORDER BY 1,2""", f["a"])

@app.get("/api/regions")
def regions(f=Depends(flt)):
    return q(f"""SELECT region AS name, count(*)::int AS claims, sum(gross_mad)::float8 AS gross, sum(ceded_mad)::float8 AS ceded
                 FROM {FACT} WHERE {f['w']} GROUP BY 1""", f["a"])

@app.get("/api/breakdown")
def breakdown(by: str = "structure", f=Depends(flt)):
    if by not in BY: raise HTTPException(400, "by invalide")
    return q(f"""SELECT {by} AS name, count(*)::int AS claims, sum(gross_mad)::float8 AS gross, sum(ceded_mad)::float8 AS ceded
                 FROM {FACT} WHERE {f['w']} GROUP BY 1 ORDER BY gross DESC""", f["a"])

@app.get("/api/capacity")
def capacity(f=Depends(flt)):
    """Capacité de référence vs cédé (sur le périmètre filtré) par traité."""
    return q(f"""SELECT t.treaty_id, t.treaty_name, t.cover_type, t.structure, t.line_of_business, t.cedant,
                        t.total_insured_value::float8 AS tiv, t.premium::float8 AS premium, t.ceded_premium::float8 AS ceded_premium,
                        t.retention::float8 AS retention, t.layer_limit::float8 AS layer_limit, t.reinstatements,
                        t.reference_capacity::float8 AS capacity, coalesce(f.claims,0)::int AS claims,
                        coalesce(f.gross,0)::float8 AS gross, coalesce(f.ceded,0)::float8 AS ceded
                 FROM marts.dim_treaty t
                 LEFT JOIN (SELECT treaty_id, count(*) AS claims, sum(gross_mad) AS gross, sum(ceded_mad) AS ceded
                            FROM {FACT} WHERE {f['w']} GROUP BY 1) f USING (treaty_id)
                 WHERE {f['wt']} ORDER BY t.treaty_id""", f["a"] + f["at"])

@app.get("/api/latest")
def latest(f=Depends(flt)):
    return q(f"""SELECT left(claim_id,8) AS id, treaty_id, region, peril, status, loss_date::text AS date,
                        gross_mad::float8 AS gross, ceded_mad::float8 AS ceded
                 FROM {FACT} WHERE {f['w']} ORDER BY event_ts DESC, claim_id LIMIT 12""", f["a"])

@app.get("/api/dq")
def dq():
    n = q("SELECT (SELECT count(*) FROM staging.claims_clean)::int AS clean, (SELECT count(*) FROM staging.claims_rejected)::int AS rejected")
    return dict(rows=q("SELECT kind, label, n, n_rejected, n_fixed FROM marts.mart_dq ORDER BY kind, n DESC"), **(n[0] if n else {}))

@app.get("/api/health")
def health(): return {"ok": True}

app.mount("/", StaticFiles(directory=os.getenv("DASH_DIR", os.path.join(os.path.dirname(__file__), "..", "dashboard")), html=True), name="ui")
