import csv

keys = {}
key = 0

with open("customer.tbl.original", mode='r') as file:
    csv_reader = csv.reader(file, delimiter='|')
    header = next(csv_reader)
    rows = []
    for row in csv_reader:
        value = keys.get(row[6])

        if value is None:
            keys[row[6]] = key
            key += 1

        row[6] = keys[row[6]]

        rows.append(row)


with open("customer.tbl", mode='w', newline='') as file:
    csv_writer = csv.writer(file, delimiter='|')
    csv_writer.writerow(header)
    csv_writer.writerows(rows)


print(keys)
