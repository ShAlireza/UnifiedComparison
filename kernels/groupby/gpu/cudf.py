import cudf
import timeit

print(cudf.__version__)


# Create a cuDF DataFrame
data = cudf.DataFrame({
    'category': ['A', 'B', 'A', 'C', 'B', 'C', 'A'] * 100000,  # Larger dataset for better timing
    'values': [10, 20, 30, 40, 50, 60, 70] * 100000
})

# Timing function
def groupby_operation():
    data.groupby('category').sum()

# Measure average execution time over 10 runs
execution_time = timeit.timeit(groupby_operation, number=10)

print(f"Average GroupBy execution time over 10 runs: {execution_time / 10:.6f} seconds")

