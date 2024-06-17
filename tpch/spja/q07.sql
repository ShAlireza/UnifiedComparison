SELECT
    n_name,
    n2.n_name AS cust_nation,
    l_extendedprice * (1 - l_discount) AS revenue,
    l_shipdate,
    l_suppkey
FROM
    nation n1
    JOIN supplier ON n1.n_nationkey = s_nationkey
    JOIN lineitem ON s_suppkey = l_suppkey
    JOIN orders ON l_orderkey = o_orderkey
    JOIN customer ON o_custkey = c_custkey
    JOIN nation n2 ON c_nationkey = n2.n_nationkey
WHERE
    ((n1.n_name = 'FRANCE' AND n2.n_name = 'GERMANY')
     OR (n1.n_name = 'GERMANY' AND n2.n_name = 'FRANCE'))
    AND l_shipdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31';


SELECT
    n_name,
    EXTRACT(YEAR FROM l_shipdate) AS l_year,
    SUM(l_extendedprice * (1 - l_discount)) AS revenue
FROM
    lineitem
    JOIN supplier ON l_suppkey = s_suppkey
    JOIN nation ON s_nationkey = n_nationkey
WHERE
    l_shipdate BETWEEN DATE '1995-01-01' AND DATE '1996-12-31'
GROUP BY
    n_name, EXTRACT(YEAR FROM l_shipdate);

