{{
    config(
        indexes=[
            {'columns': ['date_key'], 'unique': True},
            {'columns': ['date_day']},
            {'columns': ['year_month']},
            {'columns': ['fiscal_year', 'fiscal_quarter']},
        ]
    )
}}

-- Calendar & Fiscal dimension: one row per day from dim_dates_start to dim_dates_end,
-- including AdventureWorks Fiscal Calendar (Fiscal Year starts July 1),
-- plus an Unknown row (date_key = -1) for NULL dates.
with days as (
    {{ dbt_utils.date_spine(
        datepart="day",
        start_date="cast('" ~ var('dim_dates_start') ~ "' as date)",
        end_date="cast('" ~ var('dim_dates_end') ~ "' as date)"
    ) }}
),

calendar as (
    select
        {{ date_key('date_day') }}                          as date_key,
        cast(date_day as date)                              as date_day,
        cast(extract(isodow from date_day) as integer)      as day_of_week,
        trim(to_char(date_day, 'Day'))                      as day_name,
        trim(to_char(date_day, 'Dy'))                       as day_short_name,
        cast(extract(day from date_day) as integer)         as day_of_month,
        cast(extract(doy from date_day) as integer)         as day_of_year,
        cast(extract(week from date_day) as integer)        as iso_week,
        cast(date_trunc('week', date_day) as date)          as week_start_date,
        cast(extract(month from date_day) as integer)       as month_number,
        trim(to_char(date_day, 'Month'))                    as month_name,
        trim(to_char(date_day, 'Mon'))                      as month_short_name,
        to_char(date_day, 'YYYY-MM')                        as year_month,
        cast(date_trunc('month', date_day) as date)         as month_start_date,
        cast(extract(quarter from date_day) as integer)     as quarter_number,
        to_char(date_day, 'YYYY-"Q"Q')                      as year_quarter,
        cast(extract(year from date_day) as integer)        as year_number,
        -- AdventureWorks Fiscal Calendar (FY starts July 1: Jul-Sep = FQ1, ..., Apr-Jun = FQ4)
        case
            when extract(month from date_day) >= 7
            then cast(extract(year from date_day) as integer) + 1
            else cast(extract(year from date_day) as integer)
        end                                                 as fiscal_year,
        case
            when extract(month from date_day) in (7, 8, 9)   then 1
            when extract(month from date_day) in (10, 11, 12) then 2
            when extract(month from date_day) in (1, 2, 3)   then 3
            else 4
        end                                                 as fiscal_quarter,
        'FY' || cast(
            case
                when extract(month from date_day) >= 7
                then cast(extract(year from date_day) as integer) + 1
                else cast(extract(year from date_day) as integer)
            end as text
        ) || '-Q' || cast(
            case
                when extract(month from date_day) in (7, 8, 9)   then 1
                when extract(month from date_day) in (10, 11, 12) then 2
                when extract(month from date_day) in (1, 2, 3)   then 3
                else 4
            end as text
        )                                                   as fiscal_year_quarter,
        extract(isodow from date_day) in (6, 7)             as is_weekend,
        (extract(day from date_day) = 1)                    as is_month_start,
        (cast(date_day as date) = cast(date_trunc('month', date_day) + interval '1 month' - interval '1 day' as date))
                                                            as is_month_end,
        (cast(date_day as date) = cast(date_trunc('quarter', date_day) + interval '3 months' - interval '1 day' as date))
                                                            as is_quarter_end
    from days
),

unknown_member as (
    select
        -1                    as date_key,
        cast(null as date)    as date_day,
        cast(null as integer) as day_of_week,
        'Unknown'             as day_name,
        'Unk'                 as day_short_name,
        cast(null as integer) as day_of_month,
        cast(null as integer) as day_of_year,
        cast(null as integer) as iso_week,
        cast(null as date)    as week_start_date,
        cast(null as integer) as month_number,
        'Unknown'             as month_name,
        'Unk'                 as month_short_name,
        'Unknown'             as year_month,
        cast(null as date)    as month_start_date,
        cast(null as integer) as quarter_number,
        'Unknown'             as year_quarter,
        cast(null as integer) as year_number,
        cast(null as integer) as fiscal_year,
        cast(null as integer) as fiscal_quarter,
        'Unknown'             as fiscal_year_quarter,
        cast(null as boolean) as is_weekend,
        cast(null as boolean) as is_month_start,
        cast(null as boolean) as is_month_end,
        cast(null as boolean) as is_quarter_end
)

select * from calendar
union all
select * from unknown_member
