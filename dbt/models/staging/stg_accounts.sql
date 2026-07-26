-- The masked account dimension. Identifiers arrive here already hashed by the
-- pipeline (config/pii_registry.yaml); nothing in this layer can unmask them.
select
    account_id,
    customer_id,
    persona,
    region,
    cast(opened_on as date) as opened_on,
    cast(opening_balance as double) as opening_balance,
    account_number_hash,
    name_hash
from {{ source('lake', 'accounts') }}
