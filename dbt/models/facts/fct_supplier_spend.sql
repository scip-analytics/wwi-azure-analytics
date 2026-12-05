-- One row per supplier invoice: spend excl. tax by supplier and day.
with transaction_types as (
    select
        TransactionTypeID,
        TransactionTypeName,
        row_number() over (partition by TransactionTypeID order by ValidFrom desc, _extracted_at_utc desc) as version_rank
    from {{ source('bronze', 'application_transaction_types') }}
)

select
    st.SupplierTransactionID as supplier_transaction_id,
    st.SupplierID as supplier_id,
    st.PurchaseOrderID as purchase_order_id,
    cast(st.TransactionDate as date) as transaction_date,
    st.AmountExcludingTax as amount_excl_tax,
    st.TaxAmount as tax_amount,
    st.TransactionAmount as transaction_amount
from {{ source('bronze', 'purchasing_supplier_transactions') }} as st
join transaction_types as tt
    on tt.TransactionTypeID = st.TransactionTypeID
    and tt.version_rank = 1
where tt.TransactionTypeName = N'Supplier Invoice'
