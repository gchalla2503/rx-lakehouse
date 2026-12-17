-- Silver: one row per Part D drug (generic + brand name), enriched with openFDA metadata.
with partd_drugs as (
    select distinct
        {{ drug_key('gnrc_name', 'brnd_name') }} as drug_key,
        trim(gnrc_name)                         as generic_name,
        trim(brnd_name)                         as brand_name
    from {{ ref('brz_partd_prescriber_drug') }}
),

fda as (
    -- Collapse many NDC products to one row per (generic, brand) name pair.
    select
        lower(trim(generic_name)) as generic_name_lc,
        lower(trim(brand_name))   as brand_name_lc,
        min(pharm_class)          as pharm_class,
        min(labeler_name)         as labeler_name,
        count(*)                  as ndc_product_count
    from {{ ref('brz_openfda_ndc') }}
    group by 1, 2
)

select
    d.drug_key,
    d.generic_name,
    d.brand_name,
    lower(d.generic_name) = lower(d.brand_name) as is_generic,
    f.pharm_class,
    f.labeler_name,
    coalesce(f.ndc_product_count, 0)            as ndc_product_count
from partd_drugs d
left join fda f
    on lower(d.generic_name) = f.generic_name_lc
   and lower(d.brand_name) = f.brand_name_lc
