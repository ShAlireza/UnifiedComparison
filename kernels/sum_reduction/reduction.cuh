#ifndef _REDUCE_KERNEL_H_
#define _REDUCE_KERNEL_H_

#include <cooperative_groups.h>
#include <cooperative_groups/reduce.h>
#include <fstream>
#include <iostream>
#include <sstream>
#include <stdio.h>
#include <string>
#include <vector>

std::vector<long> getSuppKeys(const std::string &filename) {
  std::ifstream file(filename);
  std::string line;
  std::vector<long> suppKeys;

  if (!file.is_open()) {
    std::cerr << "Error opening file!" << std::endl;
    return suppKeys; // Return an empty vector if file cannot be opened
  }

  // Read the header line and find the index of 'suppkey'
  std::getline(file, line);
  std::stringstream headerStream(line);
  std::string column;
  std::vector<std::string> headers;
  int suppkeyIndex = -1, index = 0;

  while (std::getline(headerStream, column, '|')) {
    headers.push_back(column);
    if (column == "suppkey") {
      suppkeyIndex = index;
    }
    index++;
  }

  if (suppkeyIndex == -1) {
    std::cerr << "Column 'suppkey' not found!" << std::endl;
    return suppKeys;
  }

  while (std::getline(file, line)) {
    std::stringstream lineStream(line);
    std::string value;
    int colIndex = 0;

    while (std::getline(lineStream, value, '|')) {
      if (colIndex == suppkeyIndex) {
        suppKeys.push_back(std::stol(value)); // Convert to long and store
        break;
      }
      colIndex++;
    }
  }

  file.close();
  return suppKeys;
}

// Function to pad a vector to the next power of 2
void padToPowerOf2(std::vector<long> &vec) {
  int size = vec.size();
  int nextPowerOf2 =
      pow(2, std::ceil(std::log2(size))); // Find the next power of 2

  while (vec.size() < nextPowerOf2) {
    vec.push_back(0); // Pad with zeros
  }
}
#endif // #ifndef _REDUCE_KERNEL_H_
