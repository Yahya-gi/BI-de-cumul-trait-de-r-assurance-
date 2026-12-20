"""10 traités de réinsurance (topic `treaties_ref`). Montants en MAD."""
M = 1_000_000

def _t(i, name, cover, struct, lob, ced, tiv, ces, ret, lim, rein, prem, **gen):
    # Capacité de référence : proportionnel = budget sinistres cédé (prime cédée × LR cible 65%)
    #                         non-prop = portée × (1 + reconstitutions)
    cap = prem * ces * 0.65 if cover == "PROPORTIONAL" else lim * (1 + rein)
    return dict(treaty_id=f"TRT-{i:02d}", name=name, cover_type=cover, structure=struct,
                line_of_business=lob, cedant=ced, currency="MAD", total_insured_value=tiv * M,
                cession_pct=ces, retention=ret * M if ret else None,
                layer_limit=lim * M if lim else None, reinstatements=rein, premium=prem * M,
                reference_capacity=round(cap * M), inception_date="2026-01-01",
                expiry_date="2027-12-31", _gen=gen)  # _gen = paramètres de simulation (non publiés)

# gen: lam = sinistres/jour simulé (Poisson) · med = sinistre médian · sig = σ lognormale
#      cat_sens = sensible aux chocs CAT · regions = zones couvertes (None = tout le Maroc)
TREATIES = [
    _t(1, "QS Property Saham", "PROPORTIONAL", "QUOTA_SHARE", "Property", "Saham Assurance", 2500, .40, None, None, 0, 120, lam=1.5, med=90e3, sig=.9, cat_sens=True),
    _t(2, "Surplus Marine Wafa", "PROPORTIONAL", "SURPLUS", "Marine", "Wafa Assurance", 1200, .35, 5, 40, 0, 60, lam=1.0, med=120e3, sig=1.0, regions=["Tanger-Tétouan-Al Hoceïma", "Casablanca-Settat", "Souss-Massa", "Dakhla-Oued Ed-Dahab"]),
    _t(3, "QS Motor RMA", "PROPORTIONAL", "QUOTA_SHARE", "Motor", "RMA", 1800, .30, None, None, 0, 150, lam=4.0, med=25e3, sig=.8),
    _t(4, "Surplus Engineering AtlantaSanad", "PROPORTIONAL", "SURPLUS", "Engineering", "AtlantaSanad", 900, .45, 3, 30, 0, 45, lam=.8, med=150e3, sig=1.0),
    _t(5, "XoL Risk Property Allianz", "NON_PROPORTIONAL", "XOL_RISK", "Property", "Allianz Maroc", 3000, 0, 2, 8, 2, 14, lam=.15, med=1.5e6, sig=.7, cat_sens=True),
    _t(6, "XoL Liability Wafa", "NON_PROPORTIONAL", "XOL_RISK", "Liability", "Wafa Assurance", 1500, 0, 5, 10, 1, 9, lam=.05, med=4e6, sig=.8),
    _t(7, "XoL Cat Saham", "NON_PROPORTIONAL", "XOL_CAT", "Property", "Saham Assurance", 6000, 0, 25, 100, 1, 22, lam=.03, med=15e6, sig=1.0, cat_sens=True, regions=["Casablanca-Settat", "Rabat-Salé-Kénitra", "Tanger-Tétouan-Al Hoceïma", "Souss-Massa", "Marrakech-Safi"]),
    _t(8, "Stop Loss Motor RMA", "NON_PROPORTIONAL", "STOP_LOSS", "Motor", "RMA", 2200, 0, 60, 30, 0, 8, lam=4.5, med=30e3, sig=.8),
    _t(9, "XoL Cargo AtlantaSanad", "NON_PROPORTIONAL", "XOL_RISK", "Marine", "AtlantaSanad", 700, 0, 1.5, 6, 2, 6, lam=.2, med=1e6, sig=.7, regions=["Tanger-Tétouan-Al Hoceïma", "Casablanca-Settat", "Souss-Massa"]),
    _t(10, "Aggregate XoL Agri MAMDA", "NON_PROPORTIONAL", "XOL_AGGREGATE", "Agriculture", "MAMDA", 1000, 0, 12, 20, 0, 10, lam=.8, med=40e3, sig=1.1, regions=["Souss-Massa", "Marrakech-Safi", "Fès-Meknès", "Rabat-Salé-Kénitra", "Béni Mellal-Khénifra"]),
]

def public(t):
    """Version publiable (sans paramètres de simulation)."""
    return {k: v for k, v in t.items() if k != "_gen"}
