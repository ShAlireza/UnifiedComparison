SELECT
    ps_partkey,
    MIN(ps_supplycost) AS min_supplycost
FROM
    partsupp
    JOIN supplier ON ps_suppkey = s_suppkey
    JOIN nation ON s_nationkey = n_nationkey
    JOIN region ON n_regionkey = r_regionkey
WHERE
    r_name = 'EUROPE'
GROUP BY
    ps_partkey;
