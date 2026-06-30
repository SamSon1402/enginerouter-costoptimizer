-- The canonical transform every engine runs. DuckDB executes this directly;
-- Polars and Spark express the same logic in their own APIs.
select
    sport_category,
    sum(units_sold)   as units_sold,
    sum(gross_amount) as gross_revenue
from read_parquet('data/sport_events.parquet')
group by sport_category
order by sport_category;
