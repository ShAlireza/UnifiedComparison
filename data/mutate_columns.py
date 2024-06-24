import csv

unique_values = {}

with open("customer.tbl", mode='r') as file:
    csv_reader = csv.reader(file, delimiter='|')
    next(csv_reader)
    for i in range(10):
        row = next(csv_reader)
        value = unique_values.get(row[6])
        if value is not None:
            unique_values[row[6]] += 1
        else:
            unique_values[row[6]] = 0


print(unique_values)
