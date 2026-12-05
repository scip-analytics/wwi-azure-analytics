-- One row per supplier: its latest version.
with supplier_versions as (
    select
        SupplierID,
        SupplierName,
        SupplierCategoryID,
        PaymentDays,
        WebsiteURL,
        row_number() over (partition by SupplierID order by ValidFrom desc, _extracted_at_utc desc) as version_rank
    from {{ source('bronze', 'purchasing_suppliers') }}
)

select
    SupplierID as supplier_id,
    SupplierName as supplier_name,
    SupplierCategoryID as supplier_category_id,
    PaymentDays as payment_days,
    WebsiteURL as website_url
from supplier_versions
where version_rank = 1
