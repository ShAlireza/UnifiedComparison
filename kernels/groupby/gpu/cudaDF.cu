#include <cudf/column/column.hpp>
#include <cudf/groupby.hpp>
#include <cudf/table/table.hpp>
#include <cudf/table/table_view.hpp>

#include <rmm/cuda_device.hpp>
#include <rmm/mr/device/cuda_memory_resource.hpp>
#include <rmm/mr/device/device_memory_resource.hpp>
#include <rmm/mr/device/pool_memory_resource.hpp>

#include <chrono>
#include <iostream>
#include <numeric>
#include <vector>

int main() {
  // Read the CSV file with '|' as the delimiter
  auto csv_args = cudf::io::csv_reader_options::builder(
                      cudf::io::source_info("lineitem.tbl"))
                      .delimiter('|')
                      .build();

  auto csv_result = cudf::io::read_csv(csv_args);
  auto table = csv_result.tbl->view();
  auto column_names = csv_result.metadata.column_names;

  // Check and drop the trailing empty column if it exists
  if (column_names.back().empty()) {
    std::vector<int> columns_to_select;
    for (int i = 0; i < table.num_columns() - 1; ++i) {
      columns_to_select.push_back(i);
    }
    table = table.select(columns_to_select);
  }

  // Assuming 'suppkey' is the 3rd column (index 2)
  auto suppkey_col = table.column(2); // Adjust index if needed

  // Measure the execution time of the groupby operation
  auto start = std::chrono::high_resolution_clock::now();

  // Perform groupby on 'suppkey' and count the occurrences
  auto groupby_obj = cudf::groupby::groupby(cudf::table_view{{suppkey_col}});
  auto result = groupby_obj.count(cudf::table_view{{suppkey_col}});

  cudaDeviceSynchronize(); // Ensure all GPU operations are complete before
                           // stopping the timer
  auto end = std::chrono::high_resolution_clock::now();

  // Calculate the elapsed time in nanoseconds
  auto duration_ns =
      std::chrono::duration_cast<std::chrono::nanoseconds>(end - start).count();

  // Extract the counts from result
  auto result_counts = result.second->view();

  // Copy the counts back to host memory
  std::vector<int> h_counts(result_counts.num_rows());
  cudaMemcpy(h_counts.data(), result_counts.column(0).data<int>(),
             result_counts.num_rows() * sizeof(int), cudaMemcpyDeviceToHost);

  // Sum up all counts
  int total_count = std::accumulate(h_counts.begin(), h_counts.end(), 0);

  // Display the total count
  std::cout << "Total Count of All Groups: " << total_count << std::endl;

  // Display the execution time
  std::cout << "GroupBy execution time: " << duration_ns << " nanoseconds"
            << std::endl;

  return 0;
}
