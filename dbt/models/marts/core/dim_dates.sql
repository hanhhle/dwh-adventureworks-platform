-- Calendar dimension: one row per day from dim_dates_start to dim_dates_end,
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
        cast(extract(day from date_day) as integer)         as day_of_month,
        cast(extract(doy from date_day) as integer)         as day_of_year,
        cast(extract(week from date_day) as integer)        as iso_week,
        cast(date_trunc('week', date_day) as date)          as week_start_date,
        cast(extract(month from date_day) as integer)       as month_number,
        trim(to_char(date_day, 'Month'))                    as month_name,
        to_char(date_day, 'YYYY-MM')                        as year_month,
        cast(date_trunc('month', date_day) as date)         as month_start_date,
        cast(extract(quarter from date_day) as integer)     as quarter_number,
        to_char(date_day, 'YYYY-"Q"Q')                      as year_quarter,
        cast(extract(year from date_day) as integer)        as year_number,
        extract(isodow from date_day) in (6, 7)             as is_weekend
    from days
),

unknown_member as (
    select
        -1                    as date_key,
        cast(null as date)    as date_day,
        cast(null as integer) as day_of_week,
        'Unknown'             as day_name,
        cast(null as integer) as day_of_month,
        cast(null as integer) as day_of_year,
        cast(null as integer) as iso_week,
        cast(null as date)    as week_start_date,
        cast(null as integer) as month_number,
        'Unknown'             as month_name,
        'Unknown'             as year_month,
        cast(null as date)    as month_start_date,
        cast(null as integer) as quarter_number,
        'Unknown'             as year_quarter,
        cast(null as integer) as year_number,
        cast(null as boolean) as is_weekend
)

select * from calendar
union all
select * from unknown_member
