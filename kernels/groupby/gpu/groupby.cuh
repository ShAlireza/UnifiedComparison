#ifndef _GROUPBY_H_
#define _GROUPBY_H_

#include <cmath>
#include <fstream>
#include <iostream>
#include <sstream>
#include <stdio.h>
#include <string>
#include <vector>

std::vector<int> getSuppKeys(const std::string &filename) {
  std::ifstream file(filename);
  std::string line;
  std::vector<int> suppKeys;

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
        suppKeys.push_back(std::stoi(value)); // Convert to int and store
        break;
      }
      colIndex++;
    }
  }

  file.close();
  return suppKeys;
}

// Function to pad a vector to the next power of 2
void pad_to_multiple_n(std::vector<int> &vec, int n) {
  long size = vec.size();
  // long nextPowerOf2 =
  //     pow(2, std::ceil(std::log2(size)));
  long nextMultipleOfN = n * std::ceil(size / n);

  std::cout << "Padding from " << size << " to " << nextMultipleOfN << std::endl;

  while (vec.size() < nextMultipleOfN) {
    vec.push_back(0);
  }
}
#endif // #ifndef _GROUPBY_H_
