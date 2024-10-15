import csv
import os


def update_customer():
    keys = {}
    key = 0
    with open("customer.tbl", mode='r') as file:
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

    with open("customer.tbl", mode='r+', newline='') as file:
        csv_writer = csv.writer(file, delimiter='|')
        csv_writer.writerow(header)
        csv_writer.writerows(rows)

    os.chmod("customer.tbl", 0o660)


def update_lineitem():
    keys = {8: {}, 9: {}}
    key = {8: 0, 9: 0}

    with open("lineitem.tbl", mode='r') as file:
        csv_reader = csv.reader(file, delimiter='|')
        header = next(csv_reader)
        rows = []
        for row in csv_reader:
            col8 = keys[8].get(row[8])
            col9 = keys[9].get(row[9])

            if col8 is None:
                keys[8][row[8]] = key[8]
                key[8] += 1

            if col9 is None:
                keys[9][row[9]] = key[9]
                key[9] += 1

            row[8] = keys[8][row[8]]
            row[9] = keys[9][row[9]]

            rows.append(row)

    with open("lineitem.tbl", mode='w', newline='') as file:
        csv_writer = csv.writer(file, delimiter='|')
        csv_writer.writerow(header)
        csv_writer.writerows(rows)

    os.chmod("lineitem.tbl", 0o660)


def update_part():
    max_length = 0
    with open("part.tbl", mode='r') as file:
        csv_reader = csv.reader(file, delimiter='|')
        header = next(csv_reader)
        rows = []
        for row in csv_reader:
            if len(row[1]) > max_length:
                max_length = len(row[1])
            if len(row[1]) < 55:
                row[1] = row[1] + "#" * (55 - len(row[1]))

            rows.append(row)

    with open("part.tbl", mode='w', newline='') as file:
        csv_writer = csv.writer(file, delimiter='|')
        csv_writer.writerow(header)
        csv_writer.writerows(rows)

    os.chmod("part.tbl", 0o660)


def main():
    update_customer()
    update_lineitem()
    update_part()


if __name__ == "__main__":
    main()
