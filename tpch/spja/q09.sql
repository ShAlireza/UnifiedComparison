SELECT
    ps_partkey,
    ps_suppkey,
    SUM(l_extendedprice * (1 - l_discount)) - ps_supplycost * SUM(l_quantity) AS profit,
    EXTRACT(YEAR FROM o_orderdate) AS o_year,
    n_name
FROM
    lineitem
    JOIN orders ON l_orderkey = o_orderkey
    JOIN supplier ON l_suppkey = s_suppkey
    JOIN nation ON s_nationkey = n_nationkey
    JOIN part_supplier ON l_partkey = ps_partkey AND l_suppkey = ps_suppkey
GROUP BY
    ps_partkey, ps_suppkey, EXTRACT(YEAR FROM o_orderdate), n_name;

