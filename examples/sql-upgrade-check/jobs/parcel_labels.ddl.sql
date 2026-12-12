-- The destination of parcel_labels.sql.in: a plain MergeTree, one row a label.
CREATE TABLE labels
(
    scan_id        Int64,
    depot          String,
    band           String,
    weight_kg      Float64,
    declared       Nullable(Decimal(12, 2)),
    declared_pence Nullable(Int64),
    insured        Bool,
    note           Nullable(String),
    scanned_at     DateTime64(3)
)
ENGINE = MergeTree
ORDER BY scan_id;
