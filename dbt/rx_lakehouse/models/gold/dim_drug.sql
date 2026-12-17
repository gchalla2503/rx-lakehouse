select
    drug_key,
    generic_name,
    brand_name,
    is_generic,
    coalesce(pharm_class, 'Unknown') as pharm_class,
    labeler_name,
    ndc_product_count
from {{ ref('slv_drugs') }}
