-- Dimension traité : modalités de couverture + capacité sinistrale de référence
-- Proportionnel : capacité = prime cédée x LR cible 65% · Non-prop : portée x (1 + reconstitutions)
select treaty_id, name as treaty_name, cover_type, structure, line_of_business, cedant,
       total_insured_value, cession_pct, retention, layer_limit, reinstatements, premium,
       case when cover_type = 'PROPORTIONAL' then premium * cession_pct else premium end as ceded_premium,
       reference_capacity, inception_date, expiry_date
from {{ ref('stg_treaties') }}
