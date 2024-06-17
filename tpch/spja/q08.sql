SELECT
    r_name,
    SUM(l_extendedprice * (1 - l_discount)) AS revenue
FROM
    nation
    JOIN supplier ON n_nationkey = s_nationkey
    JOIN lineitem ON s_suppkey = l_suppkey
    JOIN part ON l_partkey = p_partkey
WHERE
    p_name LIKE '%green%'
    AND l_shipdate BETWEEN DATE '1995-04-01' AND DATE '1995-07-01'
GROUP BY
    r_name;

