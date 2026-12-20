select claim_id from {{ ref('fact_claims') }} where gross_mad <= 0
