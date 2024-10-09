import numpy as np
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D
from matplotlib.legend_handler import HandlerTuple
import matplotlib as mpl

mpl.rcParams.update({
    'font.size': 36,                    # Increase the font size for better readability
    'font.family': 'serif',             # Use a serif font like Times New Roman
    'font.serif': ['Charter'],  # Specify the serif font
    'figure.figsize': (18, 20),         # Set figure size to be consistent
    'figure.dpi': 400,                  # Ensure high resolution for publication
    'lines.linewidth': 5,               # Make lines slightly thicker for visibility
    'lines.markersize': 24,             # Larger markers to be easily distinguishable
    'axes.labelsize': 36,               # Larger axis labels
    'axes.titlesize': 36,               # Larger title size
    'axes.grid': True,                  # Enable gridlines
    'grid.alpha': 0.6,                  # Make gridlines subtle but visible
    'grid.color': "#e0e0e0",            # Light grey gridlines for subtle background
    'xtick.labelsize': 36,              # Tick label sizes
    'ytick.labelsize': 36,              
    'xtick.major.size': 8,              # Tick size and padding to make them more prominent
    'ytick.major.size': 8,
    'xtick.minor.size': 5,              # Add minor ticks for precision
    'ytick.minor.size': 5,
    'xtick.major.width': 1.5,           # Thicker major ticks
    'ytick.major.width': 1.5,
    'axes.linewidth': 1.5,              # Thicker axes lines
    'legend.fontsize': 36,              # Legend font size
    'legend.frameon': False,            # Remove legend border for a cleaner look
    'savefig.bbox': 'tight',            # Ensure no extra padding in saved figures
    'savefig.format': 'pdf',            # Default to PDF for vectorized output
    'savefig.dpi': 400,                 # High-resolution for saving
    'text.usetex': False,               # Disable LaTeX if not needed
})
import seaborn as sns
colors = sns.color_palette('Paired')

cpu_color = colors[5]
gpu_color = colors[1]
# Given values for Intel Xeon Gold 6346 CPU
peak_ops = 135  # Peak operations (in GIOPs/s)
memory_bandwidth = 297.53  # Memory bandwidth (in GB/s)

# Given values for NVIDIA A100 SXM4-80GB GPU
gpu_peak_ops_in_giops = 624000  # Peak operations for the GPU (in GOPS/s)
gpu_memory_bandwidth = 2083  # Memory bandwidth for the GPU (in GB/s)

operator_data = {
    "Filter": [0.9999984003, 35.80],
    "Project": [1.062499203, 56.59],
    "Sort": [0.8931504245, 26.30],
    "GroupBy": [1.209681418, 1.14],
    "SMJoin": [1.422475559, 3.400165496],
    "NLJoin": [4991.660624, 92.84],
    "HashJoin": [1.759871459, 0.31],
    "Aggregation": [0.4923016332, 4.70],
}

gpu_operator_data = {
    "Filter": [0.9999984003, 534.72],
    "Project": [1.062499203, 978.68],
    "Sort": [0.8931504245, 43.05],
    "GroupBy": [1.2458458, 74.18],
    "SMJoin": [1.422419521, 71.94],
    "NLJoin": [4991.660624, 543.25],
    "HashJoin": [1.862808452, 180.96],
    "Aggregation": [0.499317488, 99.08],
}

# Define markers for operators
markers = {
    "Filter": 'o',  # Circle
    "Project": 's',  # Square
    "Sort": 'D',  # Diamond
    "GroupBy": 'v',  # Downward Triangle
    "SMJoin": '^',  # Upward Triangle
    "NLJoin": '<',  # Left Triangle
    "HashJoin": '>',  # Right Triangle
    "Aggregation": 'P'  # Plus marker
}

# Operational intensity ranges for CPU and GPU
intensity_range_for_memory = np.logspace(-2, -0.35, 100)  # CPU intensity range
intensity_range_for_compute = np.logspace(-0.35, 4, 100)  # CPU intensity range

gpu_intensity_range_for_memory = np.logspace(-2, 2.47, 100)  # GPU intensity range
gpu_intensity_range_for_compute = np.logspace(2.47, 4, 100)  # GPU intensity range

# Rooflines
memory_roof = memory_bandwidth * intensity_range_for_memory
gpu_memory_roof = gpu_memory_bandwidth * gpu_intensity_range_for_memory

# Create the plot
plt.figure()

# Plot CPU and GPU rooflines
plt.plot(intensity_range_for_memory, memory_roof, color=cpu_color)
plt.axhline(y=peak_ops, xmin=0.277, color=cpu_color)
plt.plot(gpu_intensity_range_for_memory, gpu_memory_roof, color=gpu_color)
plt.axhline(y=gpu_peak_ops_in_giops, xmin=0.747, color=gpu_color)

# Mark CPU and GPU peak performance and memory bandwidth
plt.text(10, peak_ops * 1.1, f"CPU Peak IOPs/s: {peak_ops} GIOPs/s", color=cpu_color)
plt.text(5, gpu_peak_ops_in_giops * 1.1, f"GPU Peak IOPs/s: {gpu_peak_ops_in_giops} GIOPs/s", color=gpu_color)
plt.text(0.01, 4.2, f"CPU Peak BW: {memory_bandwidth} GB/s", color=cpu_color, rotation=43)
plt.text(3, 9000, f"GPU Peak BW: {gpu_memory_bandwidth} GB/s", color=gpu_color, rotation=43)

# Shading under rooflines
plt.fill_between(gpu_intensity_range_for_memory, np.minimum(gpu_peak_ops_in_giops, gpu_memory_roof), color=colors[0], alpha=0.5)
plt.fill_between(gpu_intensity_range_for_compute, gpu_peak_ops_in_giops, color=colors[6], alpha=0.5)

plt.fill_between(intensity_range_for_memory, np.minimum(peak_ops, memory_roof), color=colors[0], alpha=0.5)
plt.fill_between(intensity_range_for_compute, peak_ops, color=colors[6], alpha=0.5)

# Scatter points for CPU operators
for operator, (intensity, performance) in operator_data.items():
    if operator == "Filter":
        plt.scatter(intensity, performance, marker=markers[operator], color=cpu_color, linewidths=3, s=300, edgecolors=colors[4])
    else:
        plt.scatter(intensity, performance, marker=markers[operator], color=cpu_color, linewidths=3, s=600, edgecolors=colors[4])

# Scatter points for GPU operators
for operator, (intensity, performance) in gpu_operator_data.items():
    if operator == "Sort" or operator == "GroupBy" or operator == "SMJoin":
        plt.scatter(intensity, performance, marker=markers[operator], color=gpu_color, linewidths=3, s=200, edgecolors=colors[3])
    else:
        plt.scatter(intensity, performance, marker=markers[operator], color=gpu_color, linewidths=3, s=600, edgecolors=colors[3])

# Adding labels and titles
plt.xscale('log')
plt.xlim(0.01, 10000)
plt.yscale('log')
plt.ylim(0.1, 1.2e6)
plt.xlabel('Operational Intensity (OPs/Byte)')
plt.ylabel('Performance (GIOPs/s)')

from matplotlib import font_manager as fm

bold_font_path = 'Charter Bold.ttf'
prop = fm.FontProperties(fname=bold_font_path)

plt.text(0.013, 1.5, "memory-bound", color=cpu_color, fontproperties=prop, fontsize=34)
plt.text(20, 4, "compute-bound", color=cpu_color, fontproperties=prop, fontsize=34)

plt.text(4, 1500, "memory-bound", color=gpu_color, fontproperties=prop, fontsize=34)
plt.text(300, 7000, "compute-bound", color=gpu_color, fontproperties=prop, fontsize=34)

# Create custom legend combining both CPU (green) and GPU (blue) markers side by side for each operator
legend_elements = []
for operator in markers.keys():
    # Create CPU marker (green)
    cpu_marker = Line2D([0], [0], marker=markers[operator], color='w', 
                        markerfacecolor=cpu_color, linestyle='None')
    # Create GPU marker (blue)
    gpu_marker = Line2D([0], [0], marker=markers[operator], color='w', 
                        markerfacecolor=gpu_color, linestyle='None')

    # Append the tuple of CPU and GPU markers
    legend_elements.append((cpu_marker, gpu_marker))

# Create a list of labels with the "/" separator in the text
labels = [f'{operator}' for operator in markers.keys()]

# Combine CPU and GPU markers for each operator in a single legend entry
plt.legend(legend_elements, labels, loc='upper left', ncol=1, 
           handler_map={tuple: HandlerTuple(ndivide=None)})

plt.savefig('roofline_sf1.pdf')