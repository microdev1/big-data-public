import csv
import random

from datetime import datetime, timedelta


def generate_sample_data(num_records=100, output_file="click-analysis.csv"):
    # Column headers
    headers = ["date", "time", "user_id"]

    # Base date for sample data (current date)
    base_date = datetime.now()

    # Generate random data
    data = []
    for _ in range(num_records):
        # Random date within the last 30 days
        random_days = random.randint(0, 29)
        current_date = base_date - timedelta(days=random_days)

        # Format date as DD-Mon (e.g., 10-Jan)
        formatted_date = current_date.strftime("%d-%b")

        # Random time between 00:00 and 23:59
        hours = random.randint(0, 23)
        minutes = random.randint(0, 59)
        formatted_time = f"{hours:02d}:{minutes:02d}"

        # User ID between 1000 and 1100
        user_id = random.randint(1000, 1100)

        data.append([formatted_date, formatted_time, user_id])

    # Write data to CSV
    with open(output_file, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(headers)
        writer.writerows(data)

    print(f"Generated {num_records} records of sample data in {output_file}")
    return output_file


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Generate sample click analysis data")
    parser.add_argument(
        "-n",
        "--num-records",
        type=int,
        default=100,
        help="Number of records to generate (default: 100)",
    )
    parser.add_argument(
        "-o",
        "--output",
        type=str,
        default="click-analysis.csv",
        help="Output filename (default: click-analysis.csv)",
    )
    parser.add_argument(
        "--show", action="store_true", help="Show first 10 records of generated data"
    )

    args = parser.parse_args()

    output_file = generate_sample_data(args.num_records, args.output)

    if args.show:
        print("\nFirst 10 records:")
        with open(output_file, "r") as f:
            reader = csv.reader(f)
            for i, row in enumerate(reader):
                print(", ".join(row))
                if i >= 10:  # Header + 10 records
                    break
