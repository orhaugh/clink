-- The destination of shelf_totals.sql.in: a plain MergeTree, one row a window.
CREATE TABLE shelf_totals
(
    warehouse    String,
    sku          Int64,
    opens_ms     Int64,
    closes_ms    Int64,
    movements    Int64,
    net_quantity Nullable(Int64),
    net_value    Nullable(Decimal(38, 4))
)
ENGINE = MergeTree
ORDER BY (warehouse, sku, opens_ms);
