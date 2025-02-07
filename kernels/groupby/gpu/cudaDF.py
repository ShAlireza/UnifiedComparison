import timeit

import cudf

print(cudf.__version__)

iterations = 10


def read_lineitem():
    # return cudf.DataFrame(
    #     {
    #         "suppkey": [1, 2, 3, 4, 5],
    #         "orderkey": [1, 2, 3, 4, 5],
    #     }
    # )
    return cudf.read_csv("lineitem.tbl", delimiter="|")[["suppkey", "orderkey"]]


data = read_lineitem()
# print(data)


# Timing function
def groupby_operation():
    data.groupby("suppkey").count()


# Measure average execution time over {iterations} runs
execution_time = timeit.timeit(groupby_operation, number=iterations)

execution_time_ns = (execution_time / iterations) * 1e9


print(f"Average GroupBy execution time(ns) over {iterations} runs: {execution_time_ns :.6f}")
