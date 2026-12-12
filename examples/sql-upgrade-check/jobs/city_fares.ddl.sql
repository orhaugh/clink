-- The destination of city_fares.sql.in: a plain MergeTree, one row a window.
CREATE TABLE city_fares
(
    city         String,
    window_start Int64,
    window_end   Int64,
    rides        Int64,
    takings      Nullable(Decimal(38, 2)),
    seats        Nullable(Int64)
)
ENGINE = MergeTree
ORDER BY (city, window_start);
