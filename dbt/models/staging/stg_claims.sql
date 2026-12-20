-- Sinistres validés par Spark (1 ligne = 1 sinistre)
select * from {{ source('staging', 'claims_clean') }}
