import csv
import sys

def main():
    file_path = sys.argv[1] if len(sys.argv) > 1 else "satellite_measurements.csv"
    total_rows = 0

    with open(file_path, "r", newline="", encoding="utf-8") as f:
        reader = csv.reader(f)
        header = next(reader, None)
        if not header:
            print("Empty file or missing header.")
            return

        print("Header columns:", header)
        print("Column count:", len(header))
        print("-" * 60)

        for i, row in enumerate(reader, start=1):
            total_rows += 1
            # Print first 3 rows as proof of tokenization
            if i <= 3:
                print(f"Row {i} token count: {len(row)}")
                print("Tokens:", row)

    print("-" * 60)
    print("Total data rows:", total_rows)
    print("Total lines including header:", total_rows + 1)

if __name__ == "__main__":
    main()
