"""Generate fictional UPI data without overwriting an existing file."""
import argparse
import csv
from datetime import datetime, timedelta
from pathlib import Path
import random

COLUMNS = ['transaction_id', 'timestamp', 'sender_id', 'receiver_id', 'amount', 'transaction_type', 'merchant_category', 'device_type', 'state', 'is_fraud']


def generate(path, count=100):
    if count < 1:
        raise ValueError('count must be positive')
    rng = random.Random(20261215)
    with Path(path).open('x', newline='', encoding='utf-8') as stream:
        writer = csv.writer(stream)
        writer.writerow(COLUMNS)
        for i in range(count):
            cents = rng.randint(100, 1000000)
            writer.writerow([f'SYN{i + 1:08d}', (datetime(2026, 1, 1) + timedelta(minutes=i * 17)).strftime('%Y-%m-%d %H:%M:%S'), f'SENDER{i + 1:08d}', f'RECEIVER{rng.randint(1, 99):03d}', f'{cents // 100}.{cents % 100:02d}', rng.choice(['P2M', 'P2P']), rng.choice(['Food', 'Grocery', 'Personal']), rng.choice(['Android', 'iOS']), rng.choice(['Tamil Nadu', 'Karnataka']), int(rng.random() < 0.15)])


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', default='data/raw/upi_transactions_synthetic.csv')
    parser.add_argument('--count', type=int, default=100)
    args = parser.parse_args()
    generate(args.output, args.count)
