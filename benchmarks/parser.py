import re
import csv
import sys
from collections import defaultdict

input_file =' '
text = ''
if len(sys.argv) != 2:
    print("Usage: python script.py <input_file>")
else:
    input_file = sys.argv[1]

# Function to parse the text and extract the required information
def parse_text(file_path):
    with open(file_path, 'r') as file:
        text = file.read()

    # Regular expression to match the required information
    pattern = re.compile(r'Epoch (\d+) for operator (\w+)\s+((?:\s+"TOTAL_KERNEL_TIME": "\d+",?)+)')

    # Dictionary to store the data
    data = defaultdict(list)

    # Parse the text
    matches = pattern.findall(text)
    for match in matches:
        epoch, operator, times = match
        # Extract all kernel times for the current epoch and sum them
        kernel_times = re.findall(r'"TOTAL_KERNEL_TIME": "(\d+)"', times)
        total_time = sum(int(time) for time in kernel_times)
        data[operator].append((int(epoch), total_time))

    return data

# Function to write the extracted data to a CSV file
def write_to_csv(data, output_file):
    with open(output_file, 'w', newline='') as csvfile:
        fieldnames = ['Epoch', 'Operator', 'Time']
        writer = csv.DictWriter(csvfile, fieldnames=fieldnames)

        writer.writeheader()
        for operator, values in data.items():
            for epoch, time in values:
                writer.writerow({'Epoch': epoch, 'Operator': operator, 'Time': time})

# Function to calculate the mean kernel time for each operator
def calculate_mean_times(data):
    mean_times = {operator: sum(time for _, time in values) / len(values) for operator, values in data.items()}
    return mean_times



data = parse_text(input_file)
output_file = 'output.csv'
write_to_csv(data, output_file)

mean_times = calculate_mean_times(data)
for operator, mean_time in mean_times.items():
    print(f'Mean kernel time for operator {operator}: {mean_time:.2f}')