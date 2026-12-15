CREATE TABLE inflow_source
(
    h UInt64, row_no UInt32, sec UInt64, tx String,
    s String, r String, u UInt256, src String
)
ENGINE = ReplacingMergeTree
ORDER BY (h, row_no);

CREATE VIEW inflow_totals AS
SELECT h, left(r, 1) AS wallet_group,
       count() AS n, sum(u) AS micro_usdc
FROM inflow_source FINAL
WHERE u > 0 AND s != repeat('0', 40)
  AND left(r, 1) < '4'
  AND left(s, 1) BETWEEN '4' AND 'b'
GROUP BY h, wallet_group;
