{{
    config(
        indexes=[
            {'columns': ['customer_key'], 'unique': True},
            {'columns': ['customer_id'], 'unique': True},
            {'columns': ['customer_type']},
        ]
    )
}}

with customers as (
    select * from {{ ref('stg_aw__customers') }}
),

persons as (
    select * from {{ ref('stg_aw__persons') }}
),

stores as (
    select * from {{ ref('stg_aw__stores') }}
),

final as (
    select
        {{ dbt_utils.generate_surrogate_key(['c.customer_id']) }}   as customer_key,
        c.customer_id,
        c.customer_type,
        coalesce(st.store_name, p.full_name, 'Customer #' || c.customer_id::text) as customer_name,
        coalesce(st.store_name, 'Direct Consumer')                  as store_name,
        c.territory_id
    from customers c
    left join persons p
        on c.person_id = p.person_id
    left join stores st
        on c.store_id = st.store_id
),

unknown_member as (
    select
        '-1'                  as customer_key,
        -1                    as customer_id,
        'Unknown'             as customer_type,
        'Unknown Customer'    as customer_name,
        'Unknown'             as store_name,
        cast(null as integer) as territory_id
)

select * from final
union all
select * from unknown_member
