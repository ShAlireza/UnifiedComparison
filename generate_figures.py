import os
import re
import sys
import csv

import pandas as pd
import matplotlib.pyplot as plt
from matplotlib.patches import Patch
import seaborn as sns


class Device:
    def __init__(self, name, group, price):
        self.name = name
        self.group = group
        self.price = price


def write_results(figure_dir, operator_results):
    with open(figure_dir + "/results.csv", mode='w', newline='') as file:
        writer = csv.writer(file)
        for row in operator_results:
            writer.writerow(row)


def generate_performance_figure(
        data: pd.DataFrame,
        width,
        height,
        font_scale=1.5
):
    sns.set_theme(style="whitegrid")
    sns.set_context("paper", font_scale=font_scale)

    data["device"] = data["device"].apply(str.upper)
    data["kernel_time"] = data["kernel_time"].apply(lambda x: x / 10**9)

    ax = sns.barplot(
        data=data,
        x="sf",
        y="kernel_time",
        hue="device",
        errorbar="sd",
        palette="dark",
        alpha=0.9,
        edgecolor="white"
    )

    sns.despine(left=True)
    ax.set(xlabel="Scale Factor", ylabel="Log Time")
    ax.get_legend().set_title("")
    ax.figure.set_figwidth(width)
    ax.figure.set_figheight(height)
    hatches = ["///", "\\\\", "*"]

    colors = sns.color_palette("dark")

    color_index = 0
    for bars, hatch in zip(ax.containers, hatches):
        for bar in bars:
            bar.set_hatch(hatch)
            bar.set_facecolor(colors[color_index % len(colors)])
        color_index += 1

    # for p in ax.patches:
    #     ax.annotate(
    #         format(p.get_height(), '.9f'),
    #         (p.get_x() + p.get_width() / 2., p.get_height()),
    #         ha='center',
    #         va='center',
    #         xytext=(0, 9),
    #         textcoords='offset points',
    #         fontsize=10
    #     )

    legend_handles = [
        Patch(facecolor=colors[i % len(colors)],
              hatch=hatches[i], label=device)
        for i, device in enumerate(data['device'].unique())
    ]

    ax.legend(handles=legend_handles, title="")

    sns.move_legend(ax, "upper left", bbox_to_anchor=(1, 1), borderaxespad=0)

    ax.set_yscale("log")

    ax.get_figure().savefig(figure_dir + "/performance.pdf", dpi=400)


def generate_price_figure(
        data: pd.DataFrame,
        width,
        height,
        font_scale=1.5
):
    sns.set_theme(style="whitegrid")
    sns.set_context("paper", font_scale=font_scale)
    data["device"] = data["device"].apply(str.upper)
    data["kernel_time"] = data["kernel_time"].apply(lambda x: x / 10**9)
    data["time_per_price"] = data["kernel_time"] / data["price"]
    data["price_per_time"] = data["price"] / data["kernel_time"]

    ax = sns.barplot(
        data=data,
        x="sf",
        y="time_per_price",
        hue="device",
        errorbar="sd",
        palette="dark",
        alpha=0.9,
        edgecolor="white"
    )
    sns.despine(left=True)
    ax.set(xlabel="Scale Factor", ylabel="Log Time per Price")
    ax.get_legend().set_title("")

    ax.figure.set_figwidth(width)
    ax.figure.set_figheight(height)

    hatches = ["///", "\\\\", "*"]

    colors = sns.color_palette("dark")

    color_index = 0
    for bars, hatch in zip(ax.containers, hatches):
        for bar in bars:
            bar.set_hatch(hatch)
            bar.set_facecolor(colors[color_index % len(colors)])
        color_index += 1

    # for p in ax.patches:
    #     ax.annotate(
    #         format(p.get_height(), '.9f'),
    #         (p.get_x() + p.get_width() / 2., p.get_height()),
    #         ha='center',
    #         va='center',
    #         xytext=(0, 9),
    #         textcoords='offset points',
    #         fontsize=10
    #     )

    legend_handles = [
        Patch(facecolor=colors[i % len(colors)],
              hatch=hatches[i], label=device)
        for i, device in enumerate(data['device'].unique())
    ]

    ax.legend(handles=legend_handles, title="")

    sns.move_legend(ax, "upper left", bbox_to_anchor=(1, 1), borderaxespad=0)

    ax.set_yscale("log")

    ax.get_figure().savefig(figure_dir + "/price.pdf", dpi=400)


def generate_power_figure(
        data: pd.DataFrame,
        width,
        height,
        font_scale=1.5
):
    sns.set_theme(style="whitegrid")
    sns.set_context("paper", font_scale=font_scale)
    data["device"] = data["device"].apply(str.upper)
    data["kernel_time"] = data["kernel_time"].apply(lambda x: x / 10**9)
    # data["power"] = data["power"].apply(lambda x: x / (10**3 * 10**9))
    data["time_per_power"] = data["kernel_time"] / data["power"]
    data["power_per_time"] = data["power"] / data["kernel_time"]

    ax = sns.barplot(
        data=data,
        x="sf",
        # y="time_per_power",
        y="power",
        hue="device",
        errorbar="sd",
        palette="dark",
        alpha=0.9,
        edgecolor="white"
    )
    sns.despine(left=True)
    ax.set(xlabel="Scale Factor", ylabel="Log Power usage (J)")
    ax.get_legend().set_title("")

    ax.figure.set_figwidth(width)
    ax.figure.set_figheight(height)

    hatches = ["///", "\\\\", "*"]

    colors = sns.color_palette("dark")

    color_index = 0
    for bars, hatch in zip(ax.containers, hatches):
        for bar in bars:
            bar.set_hatch(hatch)
            bar.set_facecolor(colors[color_index % len(colors)])
        color_index += 1

    legend_handles = [
        Patch(facecolor=colors[i % len(colors)],
              hatch=hatches[i], label=device)
        for i, device in enumerate(data['device'].unique())
    ]

    # for p in ax.patches:
    #     ax.annotate(
    #         format(p.get_height(), '.9f'),
    #         (p.get_x() + p.get_width() / 2., p.get_height()),
    #         ha='center',
    #         va='center',
    #         xytext=(0, 9),
    #         textcoords='offset points',
    #         fontsize=10
    #     )

    ax.legend(handles=legend_handles, title="")

    sns.move_legend(ax, "upper left", bbox_to_anchor=(1, 1), borderaxespad=0)

    ax.set_yscale("log")

    ax.get_figure().savefig(figure_dir + "/power.pdf", dpi=400)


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


def find_avg_power_usage(dir_path):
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
    return total_sum / (3 * 10**9 * 10 ** 3)


def find_avg_power_usage_cpu(dir_path):
    total_sum = 0
    for i in range(3, 6):
        with open(dir_path + f"/run{i}.cpu.metrics", 'r') as file:
            for line in file:
                match = re.search(r'Consumed Joules:\s*(\d+[.]\d+)', line)
                if match:
                    total_sum += float(match.group(1))

    return total_sum / 3


devices = [
    # Device("amd_epyc_9254", "cpu", 2000),
    Device("intel_xeon_silver_4314_power", "cpu", 1150),
    Device("fpga", "fpga", 12000),
    Device("a100_v2", "gpu", 19500)
]

scale_factors = ["1", "5", "10"]
operators = [
    # "aggregation",
    # "compute",
    "filter",
    # "groupby",
    # "hashjoin",
    # "memory",
    # "nestedloopjoin",
    "project",
    # "scan",
    # "sort",
    # "sortmergejoin",
    # "spja"
]

benchmarks_path = sys.argv[1]
figures_output_path = sys.argv[2]

results = {}

for operator in operators:
    results[operator] = []

    for device in devices:
        for sf in scale_factors:
            avg_time = 0
            if device.group == "fpga":
                avg_time = 5 * 10 ** 6
                avg_power = 10
            else:
                avg_time = find_avg_kernel_time(
                    dir_path=benchmarks_path + "/" +
                    device.name + "/" + sf + "/" + operator
                )
                if device.group == "cpu":
                    avg_power = find_avg_power_usage_cpu(
                        dir_path=benchmarks_path + "/" +
                        device.name + "/" + sf + "/" + operator
                    )
                elif device.group == "gpu":
                    avg_power = find_avg_power_usage(
                        dir_path=benchmarks_path + "/" +
                        device.name + "/" + sf + "/" + operator
                    )
            results[operator].append(
                [sf, device.group, int(avg_time), device.price, avg_power]
            )

for operator in operators:
    figure_dir = figures_output_path + "/" + operator
    os.makedirs(figure_dir, exist_ok=False)
    write_results(figure_dir, results[operator])

    generate_performance_figure(
        data=pd.read_csv(
            figure_dir + "/results.csv",
            names=["sf", "device", "kernel_time", "price", "power"]
        ),
        width=16,
        height=8,
        font_scale=2
    )
    plt.close()

    generate_price_figure(
        data=pd.read_csv(
            figure_dir + "/results.csv",
            names=["sf", "device", "kernel_time", "price", "power"]
        ),
        width=16,
        height=8,
        font_scale=2
    )
    plt.close()

    generate_power_figure(
        data=pd.read_csv(
            figure_dir + "/results.csv",
            names=["sf", "device", "kernel_time", "price", "power"]
        ),
        width=16,
        height=8,
        font_scale=2
    )
    plt.close()
