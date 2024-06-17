SELECT
    o_orderpriority,
    COUNT(*) AS order_count
FROM
    orders
    JOIN lineitem ON o_orderkey = l_orderkey
WHERE
    l_commitdate < l_receiptdate
GROUP BY
    o_orderpriority;

