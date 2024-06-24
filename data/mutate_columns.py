import csv

unique_values = {}
key = 0

with open("customer.tbl", mode='r') as file:
    csv_reader = csv.reader(file, delimiter='|')
    next(csv_reader)
    for row in csv_reader:
        value = unique_values.get(row[6])
        if value is None:
            unique_values[row[6]] = key
            key += 1

print(unique_values)
