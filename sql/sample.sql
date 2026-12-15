SELECT
    count() AS transfer_rows,
    uniqExact(Transaction_Hash, Transfer_Index) AS distinct_pairs
FROM file('eth.parquet', Parquet)
WHERE lower(Transfer_Currency_SmartContract)
      = '0xa0b86991c6218b36c1d19d4a2e9eb0ce3606eb48'
  AND TransactionStatus_Success = 'true'
