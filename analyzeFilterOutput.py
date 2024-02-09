#! /bin/python3

import os
import re


def extract_data(data):
    filter_time_mt_p = r"Filter Total Time MultiThread: (\d+)"
    filter_time_p = r"Filter Total Time: (\d+)"
    materialization_time_mt_p = r"Data Materialization Time MultiThread: (\d+)"
    materialization_time_p = r"Data Materialization Time: (\d+)"

    match = re.search(filter_time_p, data)
    filter_time = match.group(1)

    match = re.search(filter_time_mt_p, data)
    filter_time_mt = match.group(1)

    match = re.search(materialization_time_p, data)
    materialization_time = match.group(1)

    match = re.search(materialization_time_mt_p, data)
    materialization_time_mt = match.group(1)

    return tuple(map(int, (filter_time, filter_time_mt, materialization_time, materialization_time_mt)))



def generate_csv(results_dir="filterMTProfilingResults"):
    with open("filterMTProfilingResultsMetrics.csv", "w") as metrics_csv_file:
        with open("filterMTProfilingResults.csv", "w") as csv_file:
            threads_count = sorted(map(int, os.listdir(results_dir)))
            for count in threads_count:
                filter_time = 0
                filter_time_mt = 0
                mat_time = 0
                mat_time_mt = 0

                for i, run in enumerate(
                        sorted(
                            os.listdir(os.path.join(results_dir, str(count)))
                        )
                ):
                    with open(os.path.join(results_dir, str(count), run), 'r') as file:
                        data = file.read()
                        extracted_info = extract_data(data)
                        line = ",".join(map(str, (count,) + (run,) + extracted_info));
                        csv_file.write(line)
                        csv_file.write("\n")
                        if i >= 3:
                            filter_time += extracted_info[0]
                            filter_time_mt += extracted_info[1]
                            mat_time += extracted_info[2]
                            mat_time_mt += extracted_info[3]
                avgs = [time / 3 for time in (filter_time, filter_time_mt, mat_time, mat_time_mt)]

                line = ",".join(map(str, [count,] + avgs))

                metrics_csv_file.write(line)
                metrics_csv_file.write("\n")


if __name__ == "__main__" :
    generate_csv()
