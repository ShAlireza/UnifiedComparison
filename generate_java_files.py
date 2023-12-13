import re
import sys
import os

file_name = sys.argv[1]


def extract_files(input_file):
    with open(input_file, 'r') as f:
        content = f.read()

    # Use regular expression to find matches
    matches = re.finditer(r'// codegenStageId=(\d+)', content)

    # Iterate through matches and extract content
    positions = []
    for i, match in enumerate(matches):
        stage_id = match.group(1)
        start_pos = match.start()
        positions.append(start_pos)

    print(positions)
    for i in range(len(positions)):
        # Extract content between matches
        if i == len(positions) - 1:
            file_content = content[positions[i]:]
        else:
            file_content = content[positions[i]:positions[i+1]]

        # Write content to a file named {number}.java
        output_file = f'Stage{i+1}.java'
        with open(output_file, 'w') as out_file:
            out_file.write(file_content)

        print(f'File {output_file} extracted successfully.')

if __name__ == "__main__":
    extract_files(file_name)
