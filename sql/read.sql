SELECT h, wallet_group, n, micro_usdc
FROM inflow_by_block
WHERE h <= {last_complete:UInt64}
ORDER BY h, wallet_group;
