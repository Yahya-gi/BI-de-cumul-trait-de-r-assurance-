"""Simulation des sinistres.
Modèle : N ~ Poisson(λ) plafonné à 23 sinistres/traité/jour simulé ; sévérité ~ LogNormale(médiane, σ)
=> cumul = processus de Poisson composé (queue lourde réaliste).
Choc CAT : 3%/jour, une région touchée, fréquence ×6 pour les traités `cat_sens`.
Anomalies : ~12% des messages sont corrompus (14 types) ; le type est mis dans le header Kafka `anomaly`
(vérité terrain pour tester le nettoyage Spark)."""
import os, random, unicodedata, uuid
from datetime import datetime, timedelta, timezone
import numpy as np

MAX_CLAIMS, ANOM_RATE = 23, 0.12
FX = {"MAD": 1.0, "EUR": 10.8, "USD": 9.9}  # MAD par unité de devise (repris par Spark)
_seed = int(os.getenv("SEED", random.randrange(1 << 30)))
random.seed(_seed); rng = np.random.default_rng(_seed)

# région : (ville, lat, lon, poids de densité)
REGIONS = {
    "Casablanca-Settat": ("Casablanca", 33.573, -7.590, 28), "Rabat-Salé-Kénitra": ("Rabat", 34.021, -6.842, 14),
    "Tanger-Tétouan-Al Hoceïma": ("Tanger", 35.760, -5.834, 12), "Marrakech-Safi": ("Marrakech", 31.630, -7.981, 10),
    "Fès-Meknès": ("Fès", 34.033, -5.000, 9), "Souss-Massa": ("Agadir", 30.428, -9.598, 8),
    "L'Oriental": ("Oujda", 34.687, -1.911, 5), "Béni Mellal-Khénifra": ("Béni Mellal", 32.337, -6.350, 5),
    "Drâa-Tafilalet": ("Errachidia", 31.931, -4.424, 3), "Guelmim-Oued Noun": ("Guelmim", 28.987, -10.057, 2),
    "Laâyoune-Sakia El Hamra": ("Laâyoune", 27.125, -13.163, 2), "Dakhla-Oued Ed-Dahab": ("Dakhla", 23.685, -15.958, 1),
}
PERILS = {"Property": ["fire", "flood", "earthquake", "theft"], "Marine": ["cargo_damage", "collision", "piracy"],
          "Motor": ["collision", "theft", "glass"], "Engineering": ["machinery_breakdown", "construction_defect"],
          "Liability": ["third_party_injury", "professional_error"], "Agriculture": ["drought", "hail", "frost"]}
ALIAS = {"MAD": ["dh", "Mad", "DHS"], "EUR": ["eur", "€"], "USD": ["usd", "$"]}
ANOMALIES = ["duplicate", "null_amount", "negative_amount", "amount_string", "currency_alias", "date_format",
             "date_inversion", "region_variant", "unknown_treaty", "geo_out_of_bounds", "status_variant",
             "cedant_variant", "outlier_amount", "late_event"]

def cat_shock():
    """3%/jour : retourne la région touchée par un événement CAT, sinon None."""
    return random.choice(list(REGIONS)) if rng.random() < 0.03 else None

def make_claims(t, day, cat=None):
    """Sinistres (15 champs) d'un traité pour un jour simulé `day` (date)."""
    g = t["_gen"]; lam = g["lam"] * (6 if cat and g.get("cat_sens") else 1)
    n = min(int(rng.poisson(lam)), MAX_CLAIMS)                      # Poisson plafonné à 23
    names = g.get("regions") or list(REGIONS); w = [REGIONS[r][3] for r in names]
    now = datetime.now(timezone.utc).isoformat(timespec="seconds"); out = []
    for _ in range(n):
        reg = cat if cat and g.get("cat_sens") else random.choices(names, w)[0]
        city, lat, lon, _w = REGIONS[reg]
        ccy = random.choices(list(FX), [.90, .06, .04])[0]
        amt = float(rng.lognormal(np.log(g["med"]), g["sig"]))      # sévérité lognormale (MAD)
        out.append(dict(
            claim_id=str(uuid.uuid4()), treaty_id=t["treaty_id"], cedant=t["cedant"],
            line_of_business=t["line_of_business"], region=reg, city=city,
            latitude=round(lat + rng.normal(0, .12), 4), longitude=round(lon + rng.normal(0, .12), 4),
            amount=round(amt / FX[ccy], 2), currency=ccy,
            loss_date=(day - timedelta(days=int(rng.integers(0, 11)))).isoformat(), report_date=day.isoformat(),
            status=random.choices(["open", "closed", "reopened"], [.6, .35, .05])[0],
            peril=random.choice(PERILS[t["line_of_business"]]), event_ts=now))
    return out

def _noacc(s):  # retire les accents
    return "".join(c for c in unicodedata.normalize("NFD", s) if unicodedata.category(c) != "Mn")

def inject(c):
    """Corrompt un sinistre avec proba ANOM_RATE. Retourne ([messages], tag_anomalie)."""
    if rng.random() > ANOM_RATE: return [c], "none"
    tag, c = random.choice(ANOMALIES), dict(c)
    if tag == "duplicate": return [c, dict(c)], tag                 # même claim_id rejoué
    if tag == "null_amount": c["amount"] = None
    elif tag == "negative_amount": c["amount"] = -abs(c["amount"])
    elif tag == "amount_string": c["amount"] = f"{c['amount']:,.2f}".replace(",", " ").replace(".", ",") + " " + c["currency"]
    elif tag == "currency_alias": c["currency"] = random.choice(ALIAS[c["currency"]])
    elif tag == "date_format":
        for k, f in (("loss_date", "%d/%m/%Y"), ("report_date", "%d-%m-%Y")):
            c[k] = datetime.fromisoformat(c[k]).strftime(f)
    elif tag == "date_inversion": c["loss_date"], c["report_date"] = c["report_date"], c["loss_date"]
    elif tag == "region_variant": c["region"] = random.choice([c["region"].upper(), _noacc(c["region"]).lower().replace("-", " ")])
    elif tag == "unknown_treaty": c["treaty_id"] = random.choice(["TRT-99", "trt_07", None])
    elif tag == "geo_out_of_bounds": c["latitude"], c["longitude"] = c["longitude"], c["latitude"]  # lat/lon inversés
    elif tag == "status_variant": c["status"] = random.choice(["OPEN", "Ouvert", "clos", "Closed "])
    elif tag == "cedant_variant": c["cedant"] = random.choice([f"  {c['cedant'].lower()} ", c["cedant"].upper(), c["cedant"].replace(" ", "_")])
    elif tag == "outlier_amount": c["amount"] = round(c["amount"] * 100, 2)
    elif tag == "late_event": c["event_ts"] = (datetime.fromisoformat(c["event_ts"]) - timedelta(days=3)).isoformat()  # arrivée tardive (watermark)
    return [c], tag

if __name__ == "__main__":  # test hors Kafka : python -m generator.claims
    from datetime import date
    from collections import Counter
    from .treaties import TREATIES
    n, tags = 0, Counter()
    for t in TREATIES:
        for c in make_claims(t, date.today()):
            recs, tag = inject(c); n += len(recs); tags[tag] += 1
    print(n, "messages |", dict(tags))
