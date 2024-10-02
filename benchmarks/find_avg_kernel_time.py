import re
import sys

dir_path = sys.argv[1]

# Initialize the sum variable
total_sum = 0

# Open the file and process each line

for i in range(3, 6):
    with open(dir_path + f"/run{i}.log", 'r') as file:
        for line in file:
            # Use regex to find the pattern: "TASK_KERNEL_TIME": "number"
            match = re.search(r'TASK_KERNEL_TIME"\s*:\s*"(\d+)"', line)
            if match:
                # Add the number to the total sum
                total_sum += int(match.group(1))
    
# Print the average 
print(f"{total_sum / 3}", end="")
