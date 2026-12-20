-- Qualité : anomalies injectées (header Kafka) vs corrigées/rejetées, et motifs de rejet
select 'anomaly' as kind, anomaly as label, sum(n_msgs)::int as n, sum(n_rejected)::int as n_rejected, sum(n_fixed)::int as n_fixed
from {{ source('staging', 'dq_metrics') }} group by anomaly
union all
select 'reject_reason', reject_reason, count(*)::int, count(*)::int, 0
from {{ source('staging', 'claims_rejected') }} group by reject_reason
