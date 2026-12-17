{{ config(severity='error') }}

select source_system, evidence_type, count(*) as invalid_rows
from {{ ref('int_identity_evidence') }}
where source_customer_id is null
   or source_customer_id = ''
   or source_customer_id = chr(92) || 'N'
   or source_customer_id <> regexp_replace(source_customer_id, '^[[:space:]]+|[[:space:]]+$', '')
   or evidence_status is null
   or evidence_status not in ('VALID', 'MISSING')
   or (evidence_status = 'VALID' and evidence_value is null)
   or (evidence_status = 'MISSING' and evidence_value is not null)
   or evidence_value in ('', chr(92) || 'N')
   or evidence_value <> regexp_replace(evidence_value, '^[[:space:]]+|[[:space:]]+$', '')
   or (source_system = 'web' and source_customer_id is distinct from evidence_value)
   or (evidence_type = 'email' and (
       evidence_value <> lower(evidence_value)
       or not regexp_like(evidence_value, '^[^@[:space:]]+@example[.]invalid$')
   ))
   or (evidence_type = 'web_user_id' and (
       not regexp_like(evidence_value, '^[1-9][0-9]{0,18}$')
       or (length(evidence_value) = 19 and evidence_value > '9223372036854775807')
   ))
group by source_system, evidence_type
