import re


def find_total_energy(dir_path, index):

    total_sum = 0
    with open(dir_path + f"/run{index}.cpu.metrics", 'r') as file:
        for line in file:
            match = re.search(r'Consumed Joules:\s*(\d+[.]\d+)', line)
            if match:
                total_sum += float(match.group(1))

    return total_sum


find_total_energy(".", 3)
