-- Série temporelle : sinistres par traité et par date de survenance + cumuls
with d as (
    select treaty_id, loss_date, count(*) as claims, sum(gross_mad) as gross_mad, sum(ceded_mad) as ceded_mad
    from {{ ref('fact_claims') }} group by 1, 2
)
select d.*, sum(claims) over w as cum_claims, sum(gross_mad) over w as cum_gross_mad, sum(ceded_mad) over w as cum_ceded_mad
from d window w as (partition by treaty_id order by loss_date)
