{{ config(indexes=[{'columns': ['treaty_id']}, {'columns': ['loss_date']}, {'columns': ['region']}]) }}
-- Sinistres enrichis + part du réassureur (ceded_mad) selon la structure du traité :
--  QUOTA_SHARE / SURPLUS : brut x taux de cession (taux effectif moyen pour le surplus)
--  XOL_RISK / XOL_CAT    : min(max(brut - priorité, 0), portée) par sinistre
--  STOP_LOSS / XOL_AGGREGATE : appliqué sur le CUMUL brut du traité (priorité annuelle agrégée)
--  Non-proportionnel : plafonné à la capacité (portée x (1 + reconstitutions)).
-- ceded_mad = delta du cumul cédé => la somme par traité = cumul exact.
with c as (
    select s.claim_id, s.treaty_id, t.treaty_name, t.cover_type, t.structure, t.cedant, t.line_of_business,
           s.region, s.city, s.latitude, s.longitude, s.peril, s.status, s.currency, s.amount_orig,
           s.amount_mad as gross_mad, s.loss_date, s.report_date, s.event_ts, s.dq_flags,
           t.cession_pct, t.retention, t.layer_limit, t.reference_capacity
    from {{ ref('stg_claims') }} s
    join {{ ref('dim_treaty') }} t on t.treaty_id = s.treaty_id
),
cum as (
    select c.*,
           sum(gross_mad) over w as cum_gross,
           sum(case when structure in ('QUOTA_SHARE', 'SURPLUS') then gross_mad * cession_pct
                    when structure in ('XOL_RISK', 'XOL_CAT') then least(greatest(gross_mad - retention, 0), layer_limit)
                    else 0 end) over w as cum_raw
    from c
    window w as (partition by treaty_id order by loss_date, claim_id)
),
capped as (
    select cum.*,
           case when structure in ('STOP_LOSS', 'XOL_AGGREGATE')
                then least(greatest(cum_gross - retention, 0), layer_limit) else cum_raw end as cum_unc
    from cum
),
final as (
    select capped.*,
           case when cover_type = 'NON_PROPORTIONAL' then least(cum_unc, reference_capacity) else cum_unc end as cum_ceded
    from capped
)
select claim_id, treaty_id, treaty_name, cover_type, structure, cedant, line_of_business, region, city,
       latitude, longitude, peril, status, currency, amount_orig, gross_mad, loss_date, report_date, event_ts, dq_flags,
       cum_ceded - coalesce(lag(cum_ceded) over (partition by treaty_id order by loss_date, claim_id), 0) as ceded_mad
from final
