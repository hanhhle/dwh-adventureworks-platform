with source as (
    select * from {{ source('adventureworks', 'salesorderheader') }}
)

select
    cast(salesorderid as integer)                   as sales_order_id,
    'SO' || cast(salesorderid as text)              as sales_order_number,
    cast(revisionnumber as integer)                 as revision_number,
    cast(orderdate as date)                         as order_date,
    cast(duedate as date)                           as due_date,
    cast(shipdate as date)                          as ship_date,
    cast(status as integer)                         as order_status_code,
    case cast(status as integer)
        when 1 then 'In Process'
        when 2 then 'Approved'
        when 3 then 'Backordered'
        when 4 then 'Rejected'
        when 5 then 'Shipped'
        when 6 then 'Cancelled'
        else 'Unknown'
    end                                             as order_status_name,
    cast(onlineorderflag as boolean)                as is_online_order,
    case
        when cast(onlineorderflag as boolean) then 'Online'
        else 'Reseller'
    end                                             as sales_channel,
    nullif(trim(purchaseordernumber), '')           as purchase_order_number,
    nullif(trim(accountnumber), '')                 as account_number,
    cast(customerid as integer)                     as customer_id,
    cast(salespersonid as integer)                  as salesperson_id,
    cast(territoryid as integer)                    as territory_id,
    cast(billtoaddressid as integer)                as bill_to_address_id,
    cast(shiptoaddressid as integer)                as ship_to_address_id,
    cast(shipmethodid as integer)                   as ship_method_id,
    cast(currencyrateid as integer)                 as currency_rate_id,
    cast(subtotal as numeric(14, 2))                as subtotal,
    cast(taxamt as numeric(14, 2))                  as tax_amount,
    cast(freight as numeric(14, 2))                 as freight_amount,
    cast(totaldue as numeric(14, 2))                as total_due,
    nullif(trim(comment), '')                       as order_comment,
    cast(modifieddate as timestamp)                 as modified_at,
    extracted_at
from source
