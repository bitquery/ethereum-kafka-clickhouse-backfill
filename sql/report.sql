CREATE TABLE inflow_closed
(
    h UInt64, wallet_group String,
    n UInt64, micro_usdc UInt256
)
ENGINE = MergeTree
PARTITION BY intDiv(h - 1, 10)
ORDER BY (h, wallet_group);

CREATE TABLE inflow_stage AS inflow_closed;

CREATE VIEW inflow_by_block AS
SELECT * FROM inflow_closed WHERE h <= 26634997
UNION ALL
SELECT * FROM inflow_totals WHERE h > 26634997;
