from __future__ import annotations

import argparse
import random
import string
from datetime import date, timedelta
from pathlib import Path

import polars as pl
from synthetic_data_crafter import SyntheticDataCrafter
from datetime import datetime, timedelta, date

random.seed(42)


def _random_date(start: date, end: date) -> str:
    delta = (end - start).days
    return str(start + timedelta(days=random.randint(0, delta)))


def _random_card_pan() -> str:
    """Generate a fake 16-digit card PAN (Luhn-invalid but realistic-looking)."""
    return "4" + "".join([str(random.randint(0, 9)) for _ in range(15)])


def _random_account() -> str:
    return "ACC" + "".join([str(random.randint(0, 9)) for _ in range(9)])


EXCHANGE_RATES = {"USD": 1.0, "PHP": 0.018, "EUR": 1.08, "GBP": 1.27,
                  "SGD": 0.74, "JPY": 0.0067, "AUD": 0.65}


def generate_transactions(n: int = 1000) -> pl.DataFrame:
    accounts = [_random_account() for _ in range(max(50, n // 20))]
    cards = {acc: _random_card_pan() for acc in accounts}

    schema_transactions = [
        {"label": "txn_id", "key_label": "character_sequence", "group": 'advanced',
            "options": {"format": "TXN########", "blank_percentage": 0}},
        {"label": "acct_no", "key_label": "lambda",
            "group": 'advanced', "options": {'func': lambda: random.choice(accounts)}},
        {"label": "card_pan", "key_label": "lambda",
            "group": 'advanced', "options": {'func': lambda x: cards.get(x['acct_no'], _random_card_pan())}},
        {"label": "amt", "key_label": "number", "group": 'basic',
            "options": {'min': 1.0, 'max': 5000, 'decimals': 2}},
        {"label": "ccy", "key_label": "custom_list", "group": 'basic',
            "options": {'custom_format': "USD,PHP,EUR,GBP,SGD,JPY,AUD"}},
        {"label": "txn_dt", "key_label": "datetime", "group": 'basic',
            "options": {'from_date': '01/01/2024', 'to_date': '12/31/2024', 'date_format': "yyyy-mm-dd"}},
        {"label": "exchange_rate", "key_label": "lambda",
            "group": 'advanced', "options": {'func': lambda x: EXCHANGE_RATES.get(x['ccy'], 1.0)}},
        {"label": "merchant_id", "key_label": "character_sequence", "group": 'advanced',
            "options": {"format": "MER%%%%%%%%", "blank_percentage": 0}},
        {"label": "merchant_category", "key_label": "custom_list", "group": 'basic',
            "options": {'custom_format': "RETAIL,FOOD,TRAVEL,ONLINE,ATM,UTILITY,HEALTHCARE"}},
        {"label": "merchant_country", "key_label": "custom_list", "group": 'basic',
            "options": {'custom_format': "US,PH,DE,GB,SG,JP,AU,FR,HK,CA"}},
        {"label": "card_country", "key_label": "custom_list", "group": 'basic',
            "options": {'custom_format': "US,PH,DE,GB,SG,JP,AU,FR,HK,CA"}},
        {"label": "is_online", "key_label": "boolean", "group": 'basic',
            "options": {}},
        {"label": "auth_code", "key_label": "character_sequence", "group": 'advanced',
            "options": {"format": "AUTH%%%%%%", "blank_percentage": 0}},
    ]

    return pl.DataFrame(SyntheticDataCrafter(schema_transactions).many(n).data)


def generate_customers_kyc(n: int = 200) -> pl.DataFrame:
    schema_kyc = [
        {"label": "customer_id", "key_label": "character_sequence", "group": 'advanced',
            "options": {"format": "CUST######", "blank_percentage": 0}},
        {"label": "full_name", "key_label": "full_name", "group": 'personal',
            "options": {"blank_percentage": 0}},
        {"label": "ssn", "key_label": "ssn", "group": 'personal',
            "options": {"blank_percentage": 0}},
        {"label": "dob", "key_label": "datetime", "group": 'basic',
            "options": {'from_date': '01/01/1950', 'to_date': '12/31/2000', 'date_format': "yyyy-mm-dd"}},
        {"label": "email", "key_label": "email_address", "group": 'it',
            "options": {"blank_percentage": 0}},
        {"label": "phone", "key_label": "phone", "group": 'location',
            "options": {"format": "+63##########", "blank_percentage": 0}},
        {"label": "nationality", "key_label": "custom_list", "group": 'basic',
            "options": {'custom_format': "US,PH,DE,GB,SG,JP,AU,FR,HK,CA"}},
        {"label": "kyc_status", "key_label": "custom_list", "group": 'basic',
            "options": {'custom_format': 'verified,pending,rejected,expired'}},
        {"label": "risk_level", "key_label": "custom_list", "group": 'basic',
            "options": {'custom_format': 'low,medium,high,critical'}},
        {"label": "kyc_verified_at", "key_label": "datetime", "group": 'basic',
            "options": {'from_date': '01/01/2023', 'to_date': '12/31/2024', 'date_format': "yyyy-mm-dd"}},
        {"label": "account_number", "key_label": "character_sequence", "group": 'advanced',
            "options": {"format": "ACC########", "blank_percentage": 0}},
    ]

    return pl.DataFrame(SyntheticDataCrafter(schema_kyc).many(n).data)


def generate_aml_alerts(n: int = 100) -> pl.DataFrame:
    schema_aml = [
        {"label": "alert_id", "key_label": "character_sequence", "group": 'advanced',
            "options": {"format": "AML######", "blank_percentage": 0}},
        {"label": "account_number", "key_label": "character_sequence", "group": 'advanced',
            "options": {"format": "ACC########", "blank_percentage": 0}},
        {"label": "alert_type", "key_label": "custom_list", "group": 'basic',
            "options": {'custom_format': "STRUCTURING,VELOCITY,GEOGRAPHY,SANCTIONS,PATTERN"}},
        {"label": "alert_status", "key_label": "custom_list", "group": 'basic',
            "options": {'custom_format': "OPEN,UNDER_REVIEW,CLOSED_SAR,CLOSED_NO_ACTION"}},
        {"label": "risk_score", "key_label": "number", "group": 'basic',
            "options": {'min': 0.5, 'max': 1.0, 'decimals': 4}},
        {"label": "transaction_ids", "key_label": "character_sequence", "group": 'advanced',
            "options": {"format": "TXN%%%%%%%%", "blank_percentage": 0}},
        {"label": "total_flagged_amount", "key_label": "number", "group": 'basic',
            "options": {'min': 5000, 'max': 100000, 'decimals': 2}},
        {"label": "currency", "key_label": "custom_list", "group": 'basic',
            "options": {'custom_format': "USD,PHP,EUR"}},
        {"label": "created_at", "key_label": "datetime", "group": 'basic',
            "options": {'from_date': '01/01/2024', 'to_date': '12/31/2024', 'date_format': "yyyy-mm-dd"}},
        {"label": "updated_at", "key_label": "datetime", "group": 'basic',
            "options": {'from_date': '01/01/2024', 'to_date': '12/31/2024', 'date_format': "yyyy-mm-dd"}},
        {"label": "analyst_id", "key_label": "character_sequence", "group": 'advanced',
            "options": {"format": "ANALYST%%%", "blank_percentage": 0}},
        {"label": "resolution_notes", "key_label": "character_sequence", "group": 'advanced',
            "options": {"format": "Reviewed and cleared", "blank_percentage": 0}},
    ]
    return pl.DataFrame(SyntheticDataCrafter(schema_aml).many(n).data)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Generate Finance sample data")
    parser.add_argument("--rows", type=int, default=1000,
                        help="Number of transaction rows")
    args = parser.parse_args()
    print(
        f"Generating {args.rows} transactions + proportional KYC/AML data...\n")
    base = Path("data/sample/finance/raw")
    base.mkdir(parents=True, exist_ok=True)

    datasets = {
        "transactions.csv": generate_transactions(args.rows),
        "customers_kyc.csv": generate_customers_kyc(max(50, args.rows // 5)),
        "aml_alerts.csv": generate_aml_alerts(max(20, args.rows // 50)),
    }

    for filename, df in datasets.items():
        path = base / filename
        df.write_csv(str(path))
        print(f"  ✓ {path}  ({len(df)} rows, {len(df.columns)} columns)")

    print(f"\nSample data written to {base}")
    print("Run pipelines with:")
    print("  python -m etl run --pipeline finance_transactions")
    print("  python -m etl run --pipeline finance_customers_kyc")
    print("  python -m etl run --pipeline finance_aml_alerts")
