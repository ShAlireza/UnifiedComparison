SELECT
    c_custkey,
    SUM(l_extendedprice * (1 - l_discount)) AS revenue
FROM
    customer
    JOIN orders ON c_custkey = o_custkey
    JOIN lineitem ON o_orderkey = l_orderkey
WHERE
    l_returnflag = 'R'
    AND o_orderdate >= DATE '1993-10-01'
    AND o_orderdate < DATE '1994-01-01'
GROUP BY
    c_custkey;

