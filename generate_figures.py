import os
import re
import sys
import csv

import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
from matplotlib.patches import Patch
import seaborn as sns
import matplotlib as mpl

mpl.rcParams.update({
    'font.size': 26,                    # Increase the font size for better readability
    'font.family': 'serif',             # Use a serif font like Times New Roman
    'font.serif': ['Charter'],          # Specify the serif font
    'figure.figsize': (14, 7),          # Set figure size to be consistent
    'figure.dpi': 400,                  # Ensure high resolution for publication
    'lines.linewidth': 5,               # Make lines slightly thicker for visibility
    'lines.markersize': 24,             # Larger markers to be easily distinguishable
    'axes.labelsize': 26,               # Larger axis labels
    'axes.titlesize': 26,               # Larger title size
    'axes.grid': True,                  # Enable gridlines
    'grid.alpha': 0.6,                  # Make gridlines subtle but visible
    'grid.color': "#e0e0e0",            # Light grey gridlines for subtle background
    'xtick.labelsize': 26,              # Tick label sizes
    'ytick.labelsize': 26,
    # Tick size and padding to make them more prominent
    'xtick.major.size': 8,
    'ytick.major.size': 8,
    'xtick.minor.size': 5,              # Add minor ticks for precision
    'ytick.minor.size': 5,
    'xtick.major.width': 1.5,           # Thicker major ticks
    'ytick.major.width': 1.5,
    'axes.linewidth': 1.5,              # Thicker axes lines
    'legend.fontsize': 26,              # Legend font size
    'legend.handlelength': 2.0,         # Length of legend handles
    'legend.frameon': False,            # Remove legend border for a cleaner look
    'savefig.bbox': 'tight',            # Ensure no extra padding in saved figures
    'savefig.format': 'pdf',            # Default to PDF for vectorized output
    'savefig.dpi': 400,                 # High-resolution for saving
    'text.usetex': False,               # Disable LaTeX if not needed
})

colors = sns.color_palette("Paired")
new_colors = []
for i in range(0, len(colors), 2):
    color1 = colors[i]
    color2 = colors[i + 1]
    medium_color = tuple(np.array(color1) * (1 - 0.5) + np.array(color2) * 0.5)
    new_colors.append(color2)
    new_colors.append(medium_color)
    new_colors.append(color1)
colors = new_colors


class Device:
    def __init__(self, name, group, price):
        self.name = name
        self.group = group
        self.price = price


def write_results(figure_dir, operator_results, header):
    with open(figure_dir + "/results.csv", mode='w', newline='') as file:
        writer = csv.writer(file)
        writer.writerow(header)
        for row in operator_results:
            writer.writerow(row)


def generate_performance_figure(
        data: pd.DataFrame,
):

    data["device"] = data["device"].apply(str.upper)
    data["kernel_time"] = data["kernel_time"].apply(lambda x: x / 10**9)

    unique_devices = data["device"].unique()
    unique_sf = data["sf"].unique()
    bar_width = 0.2
    bar_positions = np.arange(len(unique_sf))

    hatches = ["///", "\\\\", "*"]

    plt.figure()
    for i, device in enumerate(unique_devices):
        subset = data[data["device"] == device]
        plt.bar(
            bar_positions + i * bar_width,
            subset["kernel_time"],
            bar_width,
            label=device,
            hatch=hatches[i % len(hatches)],
            color=colors[(i*3) % len(colors)],
            edgecolor="white",
            alpha=0.9
        )

    plt.xticks(bar_positions + bar_width, unique_sf)
    plt.xlabel("Scale Factor")
    plt.ylabel("Time (s)")
    plt.yscale("log")

    # Legend
    legend_handles = [
        Patch(facecolor=colors[(i*3) % len(colors)],
              hatch=hatches[i], label=device, edgecolor='white')
        for i, device in enumerate(unique_devices)
    ]
    plt.legend(handles=legend_handles, title="", bbox_to_anchor=(1, 1))

    plt.tight_layout()
    plt.savefig(figure_dir + "/performance.pdf")
    plt.close()


def generate_performance_figure_with_transfer_time(
        data: pd.DataFrame,
):

    data["device"] = data["device"].apply(str.upper)
    data["kernel_time"] = data["kernel_time"].apply(lambda x: x / 10**9)
    data["data_transfer_time"] = data["data_transfer_time"].apply(
        lambda x: x / 10**9)

    unique_devices = data["device"].unique()
    unique_sf = data["sf"].unique()
    bar_width = 0.2
    bar_positions = np.arange(len(unique_sf))

    hatches = ["///", "\\\\", "*"]

    plt.figure()
    for i, device in enumerate(unique_devices):
        subset = data[data["device"] == device]
        plt.bar(
            bar_positions + i * bar_width,
            subset["kernel_time"] + subset["data_transfer_time"],
            bar_width,
            label=device,
            hatch=hatches[i % len(hatches)],
            color=colors[(i*3) % len(colors)],
            edgecolor="white",
            alpha=0.9
        )

    plt.xticks(bar_positions + bar_width, unique_sf)
    plt.xlabel("Scale Factor")
    plt.ylabel("Time (s)")
    plt.yscale("log")

    # Legend
    legend_handles = [
        Patch(facecolor=colors[(i*3) % len(colors)],
              hatch=hatches[i], label=device, edgecolor='white')
        for i, device in enumerate(unique_devices)
    ]
    plt.legend(handles=legend_handles, title="", bbox_to_anchor=(1, 1))

    plt.tight_layout()
    plt.savefig(figure_dir + "/performance_total.pdf")
    plt.close()


def generate_price_figure(
        data: pd.DataFrame,
):
    data["device"] = data["device"].apply(str.upper)
    data["kernel_time"] = data["kernel_time"].apply(lambda x: x / 10**9)
    data["cost"] = data["kernel_time"] * data["price"] / 3600

    unique_devices = data["device"].unique()
    unique_sf = data["sf"].unique()
    bar_width = 0.2
    bar_positions = np.arange(len(unique_sf))

    hatches = ["///", "\\\\", "*"]

    plt.figure()
    for i, device in enumerate(unique_devices):
        subset = data[data["device"] == device]
        plt.bar(
            bar_positions + i * bar_width,
            subset["cost"],
            bar_width,
            label=device,
            hatch=hatches[i % len(hatches)],
            color=colors[(i*3) % len(colors)],
            edgecolor="white",
            alpha=0.9
        )

    plt.xticks(bar_positions + bar_width, unique_sf)
    plt.xlabel("Scale Factor")
    plt.ylabel("Cost ($)")
    plt.yscale("log")

    # Legend
    legend_handles = [
        Patch(facecolor=colors[(i*3) % len(colors)],
              hatch=hatches[i], label=device, edgecolor='white')
        for i, device in enumerate(unique_devices)
    ]
    plt.legend(handles=legend_handles, title="", bbox_to_anchor=(1, 1))

    plt.tight_layout()
    plt.savefig(figure_dir + "/price.pdf")
    plt.close()


def generate_power_figure(
        data: pd.DataFrame,
):
    data["device"] = data["device"].apply(str.upper)
    data["kernel_time"] = data["kernel_time"].apply(lambda x: x / 10**9)

    unique_devices = data["device"].unique()
    unique_sf = data["sf"].unique()
    bar_width = 0.2
    bar_positions = np.arange(len(unique_sf))

    hatches = ["///", "\\\\", "*"]

    plt.figure()
    for i, device in enumerate(unique_devices):
        subset = data[data["device"] == device]
        plt.bar(
            bar_positions + i * bar_width,
            subset["power"],
            bar_width,
            label=device,
            hatch=hatches[i % len(hatches)],
            color=colors[(i*3) % len(colors)],
            edgecolor="white",
            alpha=0.9
        )

    plt.xticks(bar_positions + bar_width, unique_sf)
    plt.xlabel("Scale Factor")
    plt.ylabel("Power usage (J)")
    plt.yscale("log")

    # Legend
    legend_handles = [
        Patch(facecolor=colors[(i*3) % len(colors)],
              hatch=hatches[i], label=device, edgecolor='white')
        for i, device in enumerate(unique_devices)
    ]
    plt.legend(handles=legend_handles, title="", bbox_to_anchor=(1, 1))

    plt.tight_layout()
    plt.savefig(figure_dir + "/power.pdf")
    plt.close()


def generate_group_performance_figure(
    operator_group, data: pd.DataFrame
):
    data["device"] = data["device"].apply(str.upper)
    data["kernel_time"] = data["kernel_time"].apply(lambda x: x / 10**9)

    unique_devices = data["device"].unique()
    unique_sf = data["sf"].unique()
    bar_width = 0.1
    gap_width = 0.3  # Larger gap between different scale factors
    bar_positions = np.arange(len(unique_sf)) * (bar_width *
                                                 len(operator_group) * len(unique_devices) + gap_width)

    hatches = ["///", "\\\\", "*"]

    plt.figure()

    # Ensure correct alignment of positions
    for i, device in enumerate(unique_devices):
        for j, operator in enumerate(operator_group):
            subset = data[(data["device"] == device) &
                          (data["operator"] == operator)]

            # Adjust positions to cluster operators by the same scale factor
            for k, sf in enumerate(unique_sf):
                plt.bar(
                    bar_positions[k] + (j * bar_width) +
                    (i * len(operator_group) * bar_width),
                    subset[subset["sf"] == sf]["kernel_time"].values,
                    bar_width,
                    label=device,
                    hatch=hatches[i % len(hatches)],
                    color=colors[(i*3) % len(colors)+j],
                    edgecolor="white",
                    alpha=0.9
                )

    plt.xticks(bar_positions + (bar_width * len(unique_devices)
               * len(operator_group)) / 2, unique_sf)
    plt.xlabel("Scale Factor")
    plt.ylabel("Time (s)")
    plt.yscale("log")

    # Custom legend
    legend_handles = []
    for i, device in enumerate(unique_devices):
        for j, operator in enumerate(operator_group):
            handle = Patch(facecolor=colors[(
                i*3) % len(colors)+j], hatch=hatches[i], label=f"{operator} {device}", edgecolor='white')
            legend_handles.append(handle)

    plt.legend(handles=legend_handles, title="", bbox_to_anchor=(1, 1))

    plt.tight_layout()
    plt.savefig(figure_dir + "/performance.pdf")
    plt.close()


def generate_group_price_figure(
        operator_group, data: pd.DataFrame
):
    data["device"] = data["device"].apply(str.upper)
    data["kernel_time"] = data["kernel_time"].apply(lambda x: x / 10**9)
    data["cost"] = data["kernel_time"] * data["price"] / 3600

    unique_devices = data["device"].unique()
    unique_sf = data["sf"].unique()
    bar_width = 0.1
    gap_width = 0.3  # Larger gap between different scale factors
    bar_positions = np.arange(len(unique_sf)) * (bar_width *
                                                 len(operator_group) * len(unique_devices) + gap_width)

    hatches = ["///", "\\\\", "*"]

    plt.figure()

    # Ensure correct alignment of positions
    for i, device in enumerate(unique_devices):
        for j, operator in enumerate(operator_group):
            subset = data[(data["device"] == device) &
                          (data["operator"] == operator)]

            # Adjust positions to cluster operators by the same scale factor
            for k, sf in enumerate(unique_sf):
                plt.bar(
                    bar_positions[k] + (j * bar_width) +
                    (i * len(operator_group) * bar_width),
                    subset[subset["sf"] == sf]["cost"].values,
                    bar_width,
                    label=device,
                    hatch=hatches[i % len(hatches)],
                    color=colors[(i*3) % len(colors)+j],
                    edgecolor="white",
                    alpha=0.9
                )

    plt.xticks(bar_positions + (bar_width * len(unique_devices)
               * len(operator_group)) / 2, unique_sf)
    plt.xlabel("Scale Factor")
    plt.ylabel("Running Cost ($)")
    plt.yscale("log")

    # Custom legend
    legend_handles = []
    for i, device in enumerate(unique_devices):
        for j, operator in enumerate(operator_group):
            handle = Patch(facecolor=colors[(
                i*3) % len(colors)+j], hatch=hatches[i], label=f"{operator} {device}", edgecolor='white')
            legend_handles.append(handle)

    plt.legend(handles=legend_handles, title="", bbox_to_anchor=(1, 1))

    plt.tight_layout()
    plt.savefig(figure_dir + "/price.pdf")
    plt.close()


def generate_group_power_figure(
        operator_group, data: pd.DataFrame
):
    data["device"] = data["device"].apply(str.upper)
    data["kernel_time"] = data["kernel_time"].apply(lambda x: x / 10**9)

    unique_devices = data["device"].unique()
    unique_sf = data["sf"].unique()
    bar_width = 0.1
    gap_width = 0.3  # Larger gap between different scale factors
    bar_positions = np.arange(len(unique_sf)) * (bar_width *
                                                 len(operator_group) * len(unique_devices) + gap_width)

    hatches = ["///", "\\\\", "*"]

    plt.figure()

    # Ensure correct alignment of positions
    for i, device in enumerate(unique_devices):
        for j, operator in enumerate(operator_group):
            subset = data[(data["device"] == device) &
                          (data["operator"] == operator)]

            # Adjust positions to cluster operators by the same scale factor
            for k, sf in enumerate(unique_sf):
                plt.bar(
                    bar_positions[k] + (j * bar_width) +
                    (i * len(operator_group) * bar_width),
                    subset[subset["sf"] == sf]["power"].values,
                    bar_width,
                    label=device,
                    hatch=hatches[i % len(hatches)],
                    color=colors[(i*3) % len(colors)+j],
                    edgecolor="white",
                    alpha=0.9
                )

    plt.xticks(bar_positions + (bar_width * len(unique_devices)
               * len(operator_group)) / 2, unique_sf)
    plt.xlabel("Scale Factor")
    plt.ylabel("Power usage (J)")
    plt.yscale("log")

    # Custom legend
    legend_handles = []
    for i, device in enumerate(unique_devices):
        for j, operator in enumerate(operator_group):
            handle = Patch(facecolor=colors[(
                i*3) % len(colors)+j], hatch=hatches[i], label=f"{operator} {device}", edgecolor='white')
            legend_handles.append(handle)

    plt.legend(handles=legend_handles, title="", bbox_to_anchor=(1, 1))

    plt.tight_layout()
    plt.savefig(figure_dir + "/power.pdf")
    plt.close()


def find_avg_kernel_time(dir_path):

    total_sum = 0
    for i in range(3, 6):
        with open(dir_path + f"/run{i}.log", 'r') as file:
            for line in file:
                # Use regex to find the pattern: "TASK_KERNEL_TIME": "number"
                match = re.search(r'TASK_KERNEL_TIME"\s*:\s*"(\d+)"', line)
                if match:
                    # Add the number to the total sum
                    total_sum += int(match.group(1))

    return total_sum / 3


def find_avg_power_usage_gpu(dir_path):
    total_sum = 0
    for i in range(3, 6):
        with open(dir_path + f"/run{i}.log", 'r') as file:
            power_usage = 0
            for line in file:
                match = re.search(r'\s*"POWER_USAGE_mW"\s*:\s*"(\d+)"', line)
                if match:
                    power_usage = int(match.group(1))
                match = re.search(r'TASK_KERNEL_TIME"\s*:\s*"(\d+)"', line)
                if match:
                    total_sum += power_usage * int(match.group(1))
    return total_sum / (3 * 10**9 * 10**3)


def find_avg_total_power_usage_gpu(dir_path):
    total_sum = 0
    count = 0
    for i in range(3, 6):
        with open(dir_path + f"/run{i}.gpu.metrics", 'r') as file:
            for line in file:
                match = re.search(r'\s*"POWER_USAGE_mW"\s*:\s*"(\d+)"', line)
                if match:
                    power_usage = int(match.group(1))
                match = re.search(r'TASK_KERNEL_TIME"\s*:\s*"(\d+)"', line)
                if match:
                    total_sum += power_usage * int(match.group(1))
    return total_sum / (3 * 10**9 * 10**3)


def find_avg_power_usage_fpga(dir_path):
    total_sum = 0

    for i in range(3, 6):
        with open(dir_path + f"/run{i}.log", 'r') as file:
            for line in file:
                match = re.search(r'\s*Power\s*:\s*(\d+[.]\d*) W', line)
                if match:
                    total_sum += float(match.group(1))

    return total_sum / 3


def find_avg_power_usage_cpu(dir_path):
    total_sum = 0
    count = 0
    for i in range(3, 6):
        with open(dir_path + f"/run{i}.cpu.metrics", 'r') as file:
            for line in file:
                match = re.search(r'; Watts:\s*(\d+[.]\d+)', line)
                if match:
                    total_sum += float(match.group(1))
                    count += 1
    print(dir_path, total_sum / count)
    return total_sum / count


def find_avg_data_transfer_time(dir_path):
    total_sum = 0
    for i in range(3, 6):
        with open(dir_path + f"/run{i}.log", 'r') as file:
            for line in file:
                match = re.search(r'\s*"COPY_OUT_TIME"\s*:\s*"(\d+)"', line)
                if match:
                    total_sum += int(match.group(1))
                match = re.search(r'\s*"COPY_IN_TIME"\s*:\s*"(\d+)"', line)
                if match:
                    total_sum += int(match.group(1))
    return total_sum / 3


devices = [
    # Device("amd_epyc_9254", "cpu", 2000),
    Device("intel_xeon_silver_4314_power", "cpu", 1.61),
    Device("u250", "fpga", 1.65),
    Device("a100_v2", "gpu", 4.096575)
]

scale_factors = ["1", "5", "10"]
operators = [
    "aggregation",
    "compute",
    "filter",
    "groupby",
    "hashjoin",
    "memory",
    "nestedloopjoin",
    "project",
    "sort",
    "sortmergejoin",
    "spja"
]

benchmarks_path = sys.argv[1] if len(sys.argv) > 1 else "benchmarks"
figures_output_path = sys.argv[2] if len(sys.argv) > 2 else "figures"

results = {}

for operator in operators:
    results[operator] = []

    for device in devices:
        for sf in scale_factors:
            avg_data_transfer_time = 0

            avg_time = find_avg_kernel_time(
                dir_path=benchmarks_path + "/" +
                device.name + "/" + sf + "/" + operator
            )
            if device.group == "cpu":
                avg_power = find_avg_power_usage_cpu(
                    dir_path=benchmarks_path + "/" +
                    device.name + "/" + sf + "/" + operator
                )
                avg_power = avg_time / 10**9 * avg_power
                avg_data_transfer_time = 0
            elif device.group == "gpu":
                avg_power = find_avg_power_usage_gpu(
                    dir_path=benchmarks_path + "/" +
                    device.name + "/" + sf + "/" + operator
                )
                avg_data_transfer_time = find_avg_data_transfer_time(
                    dir_path=benchmarks_path + "/" +
                    device.name + "/" + sf + "/" + operator
                )
            elif device.group == "fpga":
                avg_power = find_avg_power_usage_fpga(
                    dir_path=benchmarks_path + "/" +
                    device.name + "_power" + "/" + sf + "/" + operator
                )
                avg_power = avg_power * avg_time / 10**9
            results[operator].append(
                [
                    sf,
                    device.group,
                    int(avg_time),
                    device.price,
                    avg_power,
                    avg_data_transfer_time,
                    device.price * int(avg_time) / (10**9 * 3600),
                    device.price * (int(avg_time) +
                                    avg_data_transfer_time) / (10**9 * 3600)
                ]
            )

for operator in operators:
    figure_dir = figures_output_path + "/" + operator
    os.makedirs(figure_dir, exist_ok=True)
    write_results(
        figure_dir, results[operator],
        header=["sf", "device", "kernel_time",
                "price", "power", "data_transfer_time",
                "total_price", "total_price_with_transfer_time"]
    )

    generate_performance_figure(
        data=pd.read_csv(
            figure_dir + "/results.csv",
        )
    )

    generate_price_figure(
        data=pd.read_csv(
            figure_dir + "/results.csv",
        )
    )

    generate_power_figure(
        data=pd.read_csv(
            figure_dir + "/results.csv",
        )
    )

    generate_performance_figure_with_transfer_time(
        data=pd.read_csv(
            figure_dir + "/results.csv",
        )
    )


operator_groups = {
    "FILTERING": ["filter", "project"],
    "AGGREGATES": ["groupby", "aggregation"],
    "JOINS": ["nestedloopjoin", "hashjoin", "sortmergejoin"],
    "SORTING": ["sort"]
}

for operator_group_name, operator_group in operator_groups.items():
    figure_dir = figures_output_path + "_combine/" + operator_group_name
    os.makedirs(figure_dir, exist_ok=True)
    combined_results = []
    for operator in operator_group:
        operator_data = pd.read_csv(
            figures_output_path + f"/{operator}/results.csv"
        )
        operator_data["operator"] = operator
        combined_results.append(operator_data)
    combined_data = pd.concat(combined_results)
    combined_data.to_csv(figure_dir + "/results.csv")
    generate_group_performance_figure(
        operator_group=operator_group,
        data=pd.read_csv(
            figure_dir + "/results.csv",
        )
    )
    generate_group_price_figure(
        operator_group=operator_group,
        data=pd.read_csv(
            figure_dir + "/results.csv",
        )
    )
    generate_group_power_figure(
        operator_group=operator_group,
        data=pd.read_csv(
            figure_dir + "/results.csv",
        )
    )
