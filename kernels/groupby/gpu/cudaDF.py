import timeit

import cudf

print(cudf.__version__)

iterations = 10

# Create a cuDF DataFrame
data = cudf.DataFrame(
    {
        "category": ["A", "B", "A", "C", "B", "C", "A"] * 100000,  # Larger dataset for better timing
        "values": [10, 20, 30, 40, 50, 60, 70] * 100000,
    }
)


# Timing function
def groupby_operation():
    data.groupby("category").sum()


# Measure average execution time over {iterations} runs
execution_time = timeit.timeit(groupby_operation, number=iterations)

execution_time_ns = (execution_time / 10) * 1e9


print(f"Average GroupBy execution time(ns) over {iterations} runs: {execution_time_ns :.6f}")
