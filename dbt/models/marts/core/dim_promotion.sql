{{
    config(
        indexes=[
            {'columns': ['promotion_key'], 'unique': True},
            {'columns': ['special_offer_id'], 'unique': True},
        ]
    )
}}

with offers as (
    select * from {{ ref('stg_aw__special_offers') }}
),

final as (
    select
        {{ dbt_utils.generate_surrogate_key(['special_offer_id']) }} as promotion_key,
        special_offer_id,
        offer_description,
        offer_type,
        offer_category,
        discount_pct,
        (special_offer_id = 1 or discount_pct = 0)                   as is_no_discount,
        start_date,
        end_date
    from offers
),

unknown_member as (
    select
        '-1'                     as promotion_key,
        -1                       as special_offer_id,
        'Unknown Promotion'      as offer_description,
        'Unknown'                as offer_type,
        'Unknown'                as offer_category,
        cast(0 as numeric(8, 4)) as discount_pct,
        true                     as is_no_discount,
        cast(null as date)       as start_date,
        cast(null as date)       as end_date
)

select * from final
union all
select * from unknown_member
