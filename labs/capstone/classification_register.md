# Data Classification Register - Qafila Trading
(Classification under NDMO / SDAIA National Data Classification Policy: Public, Restricted, Confidential, Top Secret)

| Table | Field | National Level | Personal (PII) | Analyst Action |
| :--- | :--- | :--- | :--- | :--- |
| customers | customer_id | Restricted | No | Keep |
| customers | name | Restricted | No | Keep |
| customers | customer_type | Public | No | Keep |
| customers | city | Public | No | Keep |
| customers | contact_name | Confidential | Yes | Minimise / Mask initial |
| customers | mobile | Confidential | Yes | Mask (+9665****XXXX) |
| customers | email | Confidential | Yes | Mask (***@domain) |
| customers | cr_number | Restricted | No | Drop (Minimisation) |
| customers | credit_limit_sar | Confidential | No | Drop (Minimisation) |
| suppliers | supplier_id | Restricted | No | Keep |
| suppliers | name_en / name_ar | Restricted | No | Keep |
| suppliers | country / currency | Public | No | Keep |
| suppliers | payment_terms_days | Confidential | No | Drop (Minimisation) |
| suppliers | contact_name | Confidential | Yes | Drop (Minimisation) |
| suppliers | contact_email | Confidential | Yes | Mask (***@domain) |
| suppliers | iban | Confidential | No | Drop (Minimisation) |
| suppliers | contract_ref | Confidential | No | Drop (Minimisation) |
