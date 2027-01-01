{{
    config(
        indexes=[
            {'columns': ['channel_key'], 'unique': True},
            {'columns': ['is_online_order', 'order_status_code']},
        ]
    )
}}

-- Complete Kimball Junk Dimension: Cartesian product of all valid sales channels (Online, Reseller)
-- x all 6 AdventureWorks order statuses (1..6), plus an explicit Unknown ('-1') member.
-- Guarantees zero dropped fact rows even when new order statuses appear in future batches.
with channels as (
    select true  as is_online_order, 'Online'   as sales_channel
    union all
    select false as is_online_order, 'Reseller' as sales_channel
),

statuses as (
    select 1 as order_status_code, 'In Process'  as order_status_name
    union all select 2, 'Approved'
    union all select 3, 'Backordered'
    union all select 4, 'Rejected'
    union all select 5, 'Shipped'
    union all select 6, 'Cancelled'
),

final as (
    select
        {{ dbt_utils.generate_surrogate_key(['c.is_online_order', 's.order_status_code']) }} as channel_key,
        c.is_online_order,
        c.sales_channel,
        s.order_status_code,
        s.order_status_name
    from channels c
    cross join statuses s
),

unknown_member as (
    select
        '-1'                   as channel_key,
        cast(null as boolean)  as is_online_order,
        'Unknown'              as sales_channel,
        -1                     as order_status_code,
        'Unknown'              as order_status_name
)

select * from final
union all
select * from unknown_member
