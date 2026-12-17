-- The gold fact must carry exactly the spend that silver holds (no fan-out from joins).
select s.total, f.total
from (select sum(total_drug_cost) as total from {{ ref('slv_prescriptions') }}) s
cross join (select sum(total_drug_cost) as total from {{ ref('fct_prescriptions') }}) f
where abs(s.total - f.total) > 0.01
