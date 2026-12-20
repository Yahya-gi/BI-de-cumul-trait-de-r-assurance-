-- Capacité sinistrale de référence vs consommation (cédé) + S/P sur prime cédée
select t.treaty_id, t.treaty_name, t.cover_type, t.structure, t.reference_capacity, t.ceded_premium,
       coalesce(f.claims, 0) as claims, coalesce(f.gross, 0) as gross_mad, coalesce(f.ceded, 0) as ceded_mad,
       round((100 * coalesce(f.ceded, 0) / nullif(t.reference_capacity, 0))::numeric, 1) as capacity_used_pct,
       round((100 * coalesce(f.ceded, 0) / nullif(t.ceded_premium, 0))::numeric, 1) as loss_ratio_pct
from {{ ref('dim_treaty') }} t
left join (select treaty_id, count(*) as claims, sum(gross_mad) as gross, sum(ceded_mad) as ceded
           from {{ ref('fact_claims') }} group by 1) f on f.treaty_id = t.treaty_id
