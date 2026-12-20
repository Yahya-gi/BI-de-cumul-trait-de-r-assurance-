-- Échoue si une part cédée est négative ou supérieure au brut
select claim_id from {{ ref('fact_claims') }} where ceded_mad < -0.01 or ceded_mad > gross_mad + 0.01
