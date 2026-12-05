-- One row per customer: its latest version, with the latest category name.
with customer_versions as (
    select
        CustomerID,
        CustomerName,
        BillToCustomerID,
        CustomerCategoryID,
        BuyingGroupID,
        AccountOpenedDate,
        CreditLimit,
        PaymentDays,
        IsOnCreditHold,
        row_number() over (partition by CustomerID order by ValidFrom desc, _extracted_at_utc desc) as version_rank
    from {{ source('bronze', 'sales_customers') }}
),

category_versions as (
    select
        CustomerCategoryID,
        CustomerCategoryName,
        row_number() over (partition by CustomerCategoryID order by ValidFrom desc, _extracted_at_utc desc) as version_rank
    from {{ source('bronze', 'sales_customer_categories') }}
)

select
    c.CustomerID as customer_id,
    c.CustomerName as customer_name,
    c.BillToCustomerID as bill_to_customer_id,
    c.CustomerCategoryID as customer_category_id,
    cc.CustomerCategoryName as customer_category_name,
    c.BuyingGroupID as buying_group_id,
    cast(c.AccountOpenedDate as date) as account_opened_date,
    c.CreditLimit as credit_limit,
    c.PaymentDays as payment_days,
    c.IsOnCreditHold as is_on_credit_hold
from customer_versions as c
left join category_versions as cc
    on cc.CustomerCategoryID = c.CustomerCategoryID
    and cc.version_rank = 1
where c.version_rank = 1
