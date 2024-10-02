import numpy as np
import pandas as pd
import matplotlib.pyplot as plt
from matplotlib.ticker import MaxNLocator
import seaborn as sns

sns.set_theme(style="whitegrid")
sns.set_context("paper", font_scale=1.5)


data: pd.DataFrame = pd.read_csv("results.csv", names=["sf", "device", "kernel_time"])
data["device"] = data["device"].apply(str.upper)
data["kernel_time"] = data["kernel_time"].apply(lambda x: x / 10**9)

max_time = data["kernel_time"].max()

print(max_time)

max_y_range = 0

y_ticks_step = 50

while max_y_range <= max_time:
    max_y_range += y_ticks_step

print(data)

g = sns.catplot(
    data=data,
    kind="bar",
    x="sf",
    y="kernel_time",
    hue="device",
    errorbar="sd",
    palette="dark",
    alpha=0.6,
    height=6,
)

g.despine(left=True)
g.set_axis_labels("Scale Factor", "Kernel Time (s)")
g.legend.set_title("")
g.savefig("figure.png")

# ax = plt.gca()
# ax.yaxis.set_major_locator(MaxNLocator(integer=True))
# plt.yticks(np.arange(0, max_y_range, y_ticks_step))
# plt.show()
