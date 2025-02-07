import timeit

import cudf

print(cudf.__version__)

iterations = 10


# Create a cuDF DataFrame
def read_lineitem():
    # return cudf.DataFrame(
    #     {
    #         "suppkey": [1, 2, 3, 4, 5],
    #         "orderkey": [1, 2, 3, 4, 5],
    #     }
    # )
    return cudf.read_csv("lineitem.tbl", delimiter="|")[["suppkey", "orderkey"]]


data = read_lineitem()
print(data)


# Timing function
def groupby_operation():
    result = data.groupby("suppkey").count()
    print(result)


# Measure average execution time over {iterations} runs
execution_time = timeit.timeit(groupby_operation, number=iterations)

execution_time_ns = (execution_time / iterations) * 1e9


print(f"Average GroupBy execution time(ns) over {iterations} runs: {execution_time_ns :.6f}")
