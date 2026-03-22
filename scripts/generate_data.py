from __future__ import annotations

import argparse
import random
import string
from datetime import date, timedelta
from pathlib import Path
from synthetic_data_crafter import SyntheticDataCrafter

import polars as pl


# ─────────────────────────────────────────────────────────────────────────────
# Shared helpers
# ─────────────────────────────────────────────────────────────────────────────

random.seed(42)


def rdate(start="2024-01-01", end="2024-12-31") -> str:
    s = date.fromisoformat(start)
    e = date.fromisoformat(end)
    return str(s + timedelta(days=random.randint(0, (e - s).days)))


def rdatetime(start="2024-01-01", end="2024-12-31") -> str:
    return rdate(start, end) + f" {random.randint(0, 23):02d}:{random.randint(0, 59):02d}:{random.randint(0, 59):02d}"


def rid(prefix: str, n: int = 8) -> str:
    return prefix + "".join(random.choices(string.ascii_uppercase + string.digits, k=n))


def rchoice(lst): return random.choice(lst)


def rfloat(lo, hi, dp=2): return round(random.uniform(lo, hi), dp)


def write(path: str, df: pl.DataFrame) -> None:
    p = Path(path)
    p.parent.mkdir(parents=True, exist_ok=True)
    df.write_csv(str(p))
    print(f"  ✓ {path}  ({len(df)} rows, {len(df.columns)} cols)")


# ─────────────────────────────────────────────────────────────────────────────
# Healthcare
# ─────────────────────────────────────────────────────────────────────────────


def gen_patients(n):

    schema_patients = [
        {"label": "patient_id", "key_label": "character_sequence", "group": 'advanced',
            "options": {"format": "PAT######", "blank_percentage": 0}},
        {"label": "full_name", "key_label": "full_name", "group": 'personal',
            "options": {"blank_percentage": 0}},
        {"label": "dob", "key_label": "datetime", "group": 'basic',
            "options": {'from_date': '01/01/1940', 'to_date': '12/31/2005', 'date_format': "SQL datetime"}},
        {"label": "ssn", "key_label": "ssn", "group": 'personal',
            "options": {"blank_percentage": 0}},
        {"label": "mrn", "key_label": "character_sequence", "group": 'advanced',
            "options": {"format": "MRN########", "blank_percentage": 0}},
        {"label": "gender", "key_label": "gender_binary", "group": 'personal',
            "options": {"blank_percentage": 0}},
        {"label": "blood_type", "key_label": "blood_type", "group": 'health',
            "options": {"blank_percentage": 0}},
        {"label": "admission_date", "key_label": "datetime", "group": 'basic',
            "options": {'from_date': '01/01/2023', 'to_date': '12/31/2024', 'date_format': "yyyy-mm-dd"}},
        {"label": "discharge_date", "key_label": "datetime", "group": 'basic',
            "options": {'from_date': '01/01/2023', 'to_date': '12/31/2024', 'date_format': "yyyy-mm-dd"}},
        {"label": "ward", "key_label": "custom_list", "group": 'basic',
            "options": {'custom_format': "GENERAL,ICU,PEDIATRICS,MATERNITY,SURGERY,ONCOLOGY,CARDIOLOGY"}},
        {"label": "primary_dx", "key_label": "icd10_diagnosis_code", "group": 'health',
            "options": {}},
    ]

    return pl.DataFrame(SyntheticDataCrafter(schema_patients).many(n).data)


def gen_claims(n):
    schema_claims = [
        {"label": "claim_id", "key_label": "character_sequence", "group": 'advanced',
            "options": {"format": "CLM########", "blank_percentage": 0}},
        {"label": "patient_id", "key_label": "character_sequence", "group": 'advanced',
            "options": {"format": "PAT######", "blank_percentage": 0}},
        {"label": "provider_id", "key_label": "character_sequence", "group": 'advanced',
            "options": {"format": "PROV####", "blank_percentage": 0}},
        {"label": "icd10_code", "key_label": "icd10_diagnosis_code", "group": 'health',
            "options": {"blank_percentage": 0}},
        {"label": "claim_status", "key_label": "custom_list", "group": 'basic',
            "options": {'custom_format': "SUBMITTED,UNDER_REVIEW,APPROVED,REJECTED,PAID,APPEALED"}},
        {"label": "billed_amount", "key_label": "number", "group": 'basic',
            "options": {'min': 500, 'max': 50000, 'decimals': 2}},
        {"label": "approved_amount", "key_label": "number", "group": 'basic',
            "options": {'min': 0, 'max': 40000, 'decimals': 2}},
        {"label": "submitted_date", "key_label": "datetime", "group": 'basic',
            "options": {'from_date': '01/01/2023', 'to_date': '12/31/2024', 'date_format': "yyyy-mm-dd"}},
        {"label": "processed_date", "key_label": "datetime", "group": 'basic',
            "options": {'from_date': '01/01/2023', 'to_date': '12/31/2024', 'date_format': "yyyy-mm-dd"}},
        {"label": "payer_id", "key_label": "custom_list", "group": 'basic',
            "options": {'custom_format': "PAY001,PAY002,PAY003,PAY004,PAY005,PAY006,PAY007"}},
    ]

    return pl.DataFrame(SyntheticDataCrafter(schema_claims).many(n).data)

    # ─────────────────────────────────────────────────────────────────────────────
    # E-commerce
    # ─────────────────────────────────────────────────────────────────────────────


def gen_orders(n):
    schema_orders = [
        {"label": "order_id", "key_label": "character_sequence", "group": 'advanced',
            "options": {"format": "ORD#########", "blank_percentage": 0}},
        {"label": "customer_id", "key_label": "character_sequence", "group": 'advanced',
            "options": {"format": "CUST######", "blank_percentage": 0}},
        {"label": "order_status", "key_label": "custom_list", "group": 'basic',
            "options": {'custom_format': "PENDING,CONFIRMED,SHIPPED,DELIVERED,CANCELLED,RETURNED"}},
        {"label": "order_date", "key_label": "datetime", "group": 'basic',
            "options": {'from_date': '01/01/2023', 'to_date': '12/31/2024', 'date_format': "yyyy-mm-dd"}},
        {"label": "total_amount", "key_label": "number", "group": 'basic',
            "options": {'min': 50, 'max': 15000, 'decimals': 2}},
        {"label": "currency", "key_label": "custom_list", "group": 'basic',
            "options": {'custom_format': "PHP,USD,SGD"}},
        {"label": "shipping_country", "key_label": "custom_list", "group": 'basic',
            "options": {'custom_format': "PH,SG,MY,TH,ID"}},
        {"label": "items_count", "key_label": "number", "group": 'basic',
            "options": {'min': 1, 'max': 10, 'decimals': 0}},
        {"label": "seller_id", "key_label": "character_sequence", "group": 'advanced',
            "options": {"format": "SEL#####", "blank_percentage": 0}},
        {"label": "payment_method", "key_label": "custom_list", "group": 'basic',
            "options": {'custom_format': "CREDIT_CARD,GCASH,MAYA,COD,BANK_TRANSFER,INSTALLMENT"}},
    ]

    return pl.DataFrame(SyntheticDataCrafter(schema_orders).many(n).data)


def gen_inventory(n):
    schema_inventory = [
        {"label": "sku", "key_label": "character_sequence", "group": 'advanced',
            "options": {"format": "SKU########", "blank_percentage": 0}},
        {"label": "product_name", "key_label": "character_sequence", "group": 'advanced',
            "options": {"format": "PROD_########", "blank_percentage": 0}},
        {"label": "category", "key_label": "custom_list", "group": 'basic',
            "options": {'custom_format': "ELECTRONICS,FASHION,HOME,SPORTS,BEAUTY,FOOD,BOOKS,TOYS"}},
        {"label": "qty_on_hand", "key_label": "number", "group": 'basic',
            "options": {'min': 0, 'max': 500, 'decimals': 0}},
        {"label": "qty_reserved", "key_label": "number", "group": 'basic',
            "options": {'min': 0, 'max': 50, 'decimals': 0}},
        {"label": "unit_cost", "key_label": "number", "group": 'basic',
            "options": {'min': 10, 'max': 5000, 'decimals': 2}},
        {"label": "unit_price", "key_label": "number", "group": 'basic',
            "options": {'min': 20, 'max': 8000, 'decimals': 2}},
        {"label": "warehouse_id", "key_label": "character_sequence", "group": 'advanced',
            "options": {"format": "WH##", "blank_percentage": 0}},
        {"label": "reorder_point", "key_label": "number", "group": 'basic',
            "options": {'min': 5, 'max': 50, 'decimals': 0}},
        {"label": "supplier_id", "key_label": "character_sequence", "group": 'advanced',
            "options": {"format": "SUP####", "blank_percentage": 0}},
    ]

    return pl.DataFrame(SyntheticDataCrafter(schema_inventory).many(n).data)


# ─────────────────────────────────────────────────────────────────────────────
# Telco
# ─────────────────────────────────────────────────────────────────────────────

CALL_TYPES = ["VOICE", "SMS", "DATA", "MMS"]
NETWORKS = ["4G", "5G", "3G", "2G", "WIFI_CALLING"]
CELL_IDS = [f"CELL{i:05d}" for i in range(1, 51)]


def gen_cdr(n):
    schema_cdr = [
        {"label": "cdr_id", "key_label": "character_sequence", "group": 'advanced',
            "options": {"format": "CDR##########", "blank_percentage": 0}},
        {"label": "msisdn", "key_label": "phone", "group": 'location',
            "options": {"format": "+639#########"}},
        {"label": "called_number", "key_label": "phone", "group": 'location',
            "options": {"format": "+639#########"}},
        {"label": "call_start_time", "key_label": "datetime", "group": 'basic',
            "options": {'from_date': '01/01/2023', 'to_date': '12/31/2024', 'date_format': "SQL datetime"}},
        {"label": "duration_secs", "key_label": "number", "group": 'basic',
            "options": {'min': 0, 'max': 3600, 'decimals': 0}},
        {"label": "call_type", "key_label": "custom_list", "group": 'basic',
            "options": {'custom_format': "VOICE,SMS,DATA,MMS"}},
        {"label": "network_type", "key_label": "custom_list", "group": 'basic',
            "options": {'custom_format': "4G,5G,3G,2G,WIFI_CALLING"}},
        {"label": "cell_id", "key_label": "custom_list", "group": 'basic',
            "options": {'custom_format': ",".join(CELL_IDS)}},
        {"label": "charge_amount", "key_label": "number", "group": 'basic',
            "options": {'min': 0, 'max': 50, 'decimals': 2}},
        {"label": "roaming_flag", "key_label": "boolean", "group": 'basic',
            "options": {}},
    ]

    return pl.DataFrame(SyntheticDataCrafter(schema_cdr).many(n).data)


def gen_subscribers(n):
    schema_subscribers = [
        {"label": "subscriber_id", "key_label": "character_sequence", "group": 'advanced',
            "options": {"format": "SUB##########", "blank_percentage": 0}},
        {"label": "msisdn", "key_label": "phone", "group": 'location',
            "options": {"format": "+6391########"}},
        {"label": "full_name", "key_label": "full_name", "group": 'personal',
            "options": {"blank_percentage": 0}},
        {"label": "plan_code", "key_label": "custom_list", "group": 'basic',
            "options": {'custom_format': "GO50,GO99,GO149,UNLI199,UNLI599,BIDA999,DATA299"}},
        {"label": "plan_type", "key_label": "custom_list", "group": 'basic',
            "options": {'custom_format': "PREPAID,POSTPAID,HYBRID"}},
        {"label": "status", "key_label": "custom_list", "group": 'basic',
            "options": {'custom_format': "ACTIVE,SUSPENDED,TERMINATED,PORTED_OUT"}},
        {"label": "activation_date", "key_label": "datetime", "group": 'basic',
            "options": {'from_date': '01/01/2020', 'to_date': '12/31/2024', 'date_format': "yyyy-mm-dd"}},
        {"label": "monthly_arpu", "key_label": "number", "group": 'basic',
            "options": {'min': 50, 'max': 999, 'decimals': 2}},
        {"label": "churn_score", "key_label": "number", "group": 'basic',
            "options": {'min': 0, 'max': 1, 'decimals': 4}},
    ]

    return pl.DataFrame(SyntheticDataCrafter(schema_subscribers).many(n).data)


def gen_payroll_runs(n):
    schema_payroll = [
        {"label": "payroll_id", "key_label": "character_sequence", "group": 'advanced',
            "options": {"format": "PAY##########", "blank_percentage": 0}},
        {"label": "employee_id", "key_label": "character_sequence", "group": 'advanced',
            "options": {"format": "EMP######", "blank_percentage": 0}},
        {"label": "pay_date", "key_label": "datetime", "group": 'basic',
            "options": {'from_date': '01/01/2023', 'to_date': '12/31/2024', 'date_format': "yyyy-mm-dd"}},
        {"label": "pay_period", "key_label": "custom_list", "group":    'basic',
            "options": {'custom_format': "2024-01,2024-02,2024-03,2024-04,2024-05,2024-06,2024-07,2024-08,2024-09,2024-10,2024-11,2024-12"}},
        {"label": "gross_pay", "key_label": "number", "group": 'basic',
            "options": {'min': 25000, 'max': 200000, 'decimals': 2}},
        {"label": "net_pay", "key_label": "number", "group": 'basic',
            "options": {'min': 20000, 'max': 180000, 'decimals': 2}},
        {"label": "tax_withheld", "key_label": "number", "group": 'basic',
            "options": {'min': 1000, 'max': 30000, 'decimals': 2}},
        {"label": "sss_contrib", "key_label": "number", "group": 'basic',
            "options": {'min': 500, 'max': 1600, 'decimals': 2}},
        {"label": "philhealth", "key_label": "number", "group": 'basic',
            "options": {'min': 400, 'max': 1800, 'decimals': 2}},
        {"label": "pagibig", "key_label": "number", "group": 'basic',
            "options": {'min': 100, 'max': 200, 'decimals': 2}},
        {"label": "status", "key_label": "custom_list", "group": 'basic',
            "options": {'custom_format': "PROCESSED,PENDING,REVERSED,CANCELLED"}},
    ]

    return pl.DataFrame(SyntheticDataCrafter(schema_payroll).many(n).data)

# ─────────────────────────────────────────────────────────────────────────────
# Logistics
# ─────────────────────────────────────────────────────────────────────────────


def gen_shipments(n):
    schema_shipments = [
        {"label": "tracking_number", "key_label": "character_sequence", "group": 'advanced',
         "options": {"format": "TRK############", "blank_percentage": 0}},
        {"label": "carrier", "key_label": "custom_list", "group": 'basic',
         "options": {'custom_format': "J&T,LBC,JRS,GRAB,LALAMOVE,DHL,FEDEX"}},
        {"label": "status", "key_label": "custom_list", "group": 'basic', "options": {
            'custom_format': "CREATED,PICKED_UP,IN_TRANSIT,OUT_FOR_DELIVERY,DELIVERED,RETURNED"}},
        {"label": "sender_name", "key_label": "full_name", "group": 'personal',
            "options": {"blank_percentage": 0}},
        {"label": "recipient_name", "key_label": "full_name", "group": 'personal',
            "options": {"blank_percentage": 0}},
        {"label": "origin_city", "key_label": "custom_list", "group": 'basic',
         "options": {'custom_format': "Manila,Cebu,Davao,Quezon,Makati,Taguig,Pasig,Cagayan de Oro,Iloilo,Bacolod"}},
        {"label": "dest_city", "key_label": "custom_list", "group": 'basic',
         "options": {'custom_format': "Manila,Cebu,Davao,Quezon,Makati,Taguig,Pasig,Cagayan de Oro,Iloilo,Bacolod"}},
        {"label": "weight_kg", "key_label": "number", "group": 'basic',
            "options": {'min': 0.1, 'max': 50, 'decimals': 1}},
        {"label": "declared_value", "key_label": "number", "group": 'basic',
            "options": {'min': 100, 'max': 10000}},
        {"label": "estimated_delivery", "key_label": "datetime", "group": 'basic',
            "options": {'from_date': '01/01/2023', 'to_date': '12/31/2025', 'date_format': "yyyy-mm-dd"}},
        {"label": "updated_at", "key_label": "lambda",
            "group": 'advanced', "options": {'func': lambda: rdatetime()}},
    ]
    return pl.DataFrame(SyntheticDataCrafter(schema_shipments).many(n).data)


# ─────────────────────────────────────────────────────────────────────────────
# HR
# ─────────────────────────────────────────────────────────────────────────────

def gen_employees(n):
    schema_employees = [
        {"label": "employee_id", "key_label": "character_sequence", "group": 'advanced',
         "options": {"format": "TRK#######", "blank_percentage": 0}},
        {"label": "recipient_name", "key_label": "full_name", "group": 'personal',
            "options": {"blank_percentage": 0}},
        {"label": "email", "key_label": "email_address", "group": 'it',
            "options": {"blank_percentage": 0}},
        {"label": "national_id", "key_label": "character_sequence", "group": 'advanced',
            "options": {"format": "###########", "blank_percentage": 0}},
        {"label": "department", "key_label": "custom_list", "group": 'basic',
         "options": {'custom_format': "ENGINEERING,FINANCE,HR,MARKETING,OPS,SALES,LEGAL,IT,PRODUCT"}},
        {"label": "job_title", "key_label": "custom_list", "group": 'basic',
         "options": {'custom_format': "Engineer,Analyst,Manager,Director,Specialist,Lead,Coordinator,VP,Associate"}},
        {"label": "base_salary", "key_label": "number", "group": 'basic',
            "options": {'min': 20000, 'max': 500000}},
        {"label": "hire_date", "key_label": "datetime", "group": 'basic',
            "options": {'from_date': '01/01/2015', 'to_date': '12/31/2025', 'date_format': "yyyy-mm-dd"}},
        {"label": "employment_type", "key_label": "custom_list", "group": 'basic',
         "options": {'custom_format': "FULL_TIME,PART_TIME,CONTRACT,INTERN"}},
        {"label": "manager_id", "key_label": "lambda",
            "group": 'advanced', "options": {'func': lambda: f"EMP{random.randint(1, max(1, n//10)):07d}"}},
        {"label": "cost_centre", "key_label": "character_sequence", "group": 'advanced',
         "options": {"format": "CC###", "blank_percentage": 0}},
    ]

    return pl.DataFrame(SyntheticDataCrafter(schema_employees).many(n).data)


# ─────────────────────────────────────────────────────────────────────────────
# Retail Banking (POS)
# ─────────────────────────────────────────────────────────────────────────────

def gen_pos_transactions(n):
    schema_pos = [
        {"label": "pos_txn_id", "key_label": "character_sequence", "group": 'advanced',
         "options": {"format": "POS#######", "blank_percentage": 0}},
        {"label": "card_number", "key_label": "character_sequence", "group": 'advanced',
         "options": {"format": "#############", "blank_percentage": 0}},
        {"label": "merchant_id", "key_label": "character_sequence", "group": 'advanced',
         "options": {"format": "MER#######", "blank_percentage": 0}},
        {"label": "terminal_id", "key_label": "character_sequence", "group": 'advanced',
         "options": {"format": "TRM#######", "blank_percentage": 0}},
        {"label": "amount", "key_label": "number", "group": 'basic',
         "options": {'min': 50, 'max': 1000000}},
        {"label": "currency", "key_label": "custom_list", "group": 'basic',
         "options": {'custom_format': "PHP,USD"}},
        {"label": "txn_type", "key_label": "custom_list", "group": 'basic',
         "options": {'custom_format': "PURCHASE,REFUND,VOID,REVERSAL,CASH_ADVANCE"}},
        {"label": "txn_timestamp", "key_label": "lambda",
            "group": 'advanced', "options": {'func': lambda:  rdatetime()}},
        {"label": "auth_response", "key_label": "custom_list", "group": 'basic',
         "options": {'custom_format': "APPROVED,DECLINED,REFERRAL,ERROR,TIMEOUT"}},
        {"label": "is_fraud_flag", "key_label": "custom_list", "group": 'basic',
         "options": {'custom_format': "True,True,True,True,False"}},
    ]

    return pl.DataFrame(SyntheticDataCrafter(schema_pos).many(n).data)


# ─────────────────────────────────────────────────────────────────────────────
# Insurance
# ─────────────────────────────────────────────────────────────────────────────

CLAIM_TYPES = ["AUTO", "PROPERTY", "HEALTH", "LIFE", "LIABILITY", "TRAVEL"]
CLAIM_STATUSES_INS = ["FNOL", "UNDER_INVESTIGATION",
                      "APPROVED", "DENIED", "SETTLED", "CLOSED"]


def gen_insurance_claims(n):
    schema_insurance = [
        {"label": "pos_txn_id", "key_label": "character_sequence", "group": 'advanced',
         "options": {"format": "ICL#######", "blank_percentage": 0}},
        {"label": "policy_number", "key_label": "number", "group": 'basic',
         "options": {'min': 1000000, 'max': 9999999}},
        {"label": "claimant_id", "key_label": "character_sequence", "group": 'advanced',
         "options": {"format": "CLI##########", "blank_percentage": 0}},
        {"label": "claim_type", "key_label": "custom_list", "group": 'basic',
         "options": {'custom_format': "AUTO,PROPERTY,HEALTH,LIFE,LIABILITY,TRAVEL"}},
        {"label": "claim_status", "key_label": "custom_list", "group": 'basic',
         "options": {'custom_format': "FNOL,UNDER_INVESTIGATION,APPROVED,DENIED,SETTLED,CLOSED"}},
        {"label": "loss_amount", "key_label": "number", "group": 'basic',
         "options": {'min': 1000, 'max': 2000000}},
        {"label": "reserve_amount", "key_label": "number", "group": 'basic',
         "options": {'min': 500, 'max': 1500000}},
        {"label": "paid_amount", "key_label": "number", "group": 'basic',
         "options": {'min': 0, 'max': 1000000}},
        {"label": "fnol_date", "key_label": "datetime", "group": 'basic',
            "options": {'from_date': '01/01/2024', 'to_date': '12/31/2025', 'date_format': "yyyy-mm-dd"}},
        {"label": "settled_date", "key_label": "lambda",
            "group": 'advanced', "options": {'func': lambda:  rdate() if random.random() > 0.4 else None}},
    ]

    return pl.DataFrame(SyntheticDataCrafter(schema_insurance).many(n).data)

    # ─────────────────────────────────────────────────────────────────────────────
    # Energy
    # ─────────────────────────────────────────────────────────────────────────────


def gen_meter_reads(n):

    schema_meter_reads = [
        {"label": "read_id", "key_label": "character_sequence", "group": 'advanced',
         "options": {"format": "RD#######", "blank_percentage": 0}},
        {"label": "meter_id", "key_label": "character_sequence", "group": 'advanced',
         "options": {"format": "MTR#######", "blank_percentage": 0}},
        {"label": "account_id", "key_label": "character_sequence", "group": 'advanced',
         "options": {"format": "ACC#######", "blank_percentage": 0}},
        {"label": "read_timestamp", "key_label": "lambda",
            "group": 'advanced', "options": {'func': lambda:  rdatetime()}},
        {"label": "kwh_reading", "key_label": "number", "group": 'basic',
         "options": {'min': 0, 'max': 9999}},
        {"label": "read_type", "key_label": "custom_list", "group": 'basic',
         "options": {'custom_format': "ACTUAL,ESTIMATED,CORRECTED,FINAL"}},
        {"label": "tariff_zone", "key_label": "custom_list", "group": 'basic',
         "options": {'custom_format': "RESIDENTIAL,COMMERCIAL,INDUSTRIAL,AGRICULTURAL"}},
        {"label": "tamper_flag", "key_label": "custom_list", "group": 'basic',
         "options": {'custom_format': "True,True,True,True,True,True,True,True,True,True,True,True,False"}},
        {"label": "quality_flag", "key_label": "custom_list", "group": 'basic',
         "options": {'custom_format': "OK,SUSPECT,INVALID,CORRECTED"}},
    ]

    return pl.DataFrame(SyntheticDataCrafter(schema_meter_reads).many(n).data)


# ─────────────────────────────────────────────────────────────────────────────
# Real Estate
# ─────────────────────────────────────────────────────────────────────────────

def gen_listings(n):

    schema_listings = [
        {"label": "listing_id", "key_label": "character_sequence", "group": 'advanced',
         "options": {"format": "LST#######", "blank_percentage": 0}},
        {"label": "property_type", "key_label": "custom_list", "group": 'basic',
         "options": {'custom_format': "CONDO,HOUSE_LOT,TOWNHOUSE,COMMERCIAL,LAND,APARTMENT"}},
        {"label": "listing_status", "key_label": "custom_list", "group": 'basic',
         "options": {'custom_format': "ACTIVE,UNDER_OFFER,SOLD,WITHDRAWN,EXPIRED"}},
        {"label": "asking_price", "key_label": "number", "group": 'basic',
         "options": {'min': 500000, 'max': 50000000}},
        {"label": "floor_area_sqm", "key_label": "number", "group": 'basic',
         "options": {'min': 10, 'max': 1000}},
        {"label": "bedrooms", "key_label": "number", "group": 'basic',
         "options": {'min': 0, 'max': 6}},
        {"label": "city", "key_label": "custom_list", "group": 'basic',
         "options": {'custom_format': "Manila,Cebu,Davao,Quezon,Makati,Taguig,Pasig,Cagayan de Oro,Iloilo,Bacolod"}},
        {"label": "province", "key_label": "custom_list", "group": 'basic',
         "options": {'custom_format': "Manila,Cebu,Davao,Quezon,Makati,Taguig,Pasig,Cagayan de Oro,Iloilo,Bacolod"}},
        {"label": "owner_id", "key_label": "character_sequence", "group": 'advanced',
         "options": {"format": "OWN#######", "blank_percentage": 0}},
        {"label": "listed_date", "key_label": "lambda",
            "group": 'advanced', "options": {'func': lambda:  rdate()}},
        {"label": "agent_id", "key_label": "character_sequence", "group": 'advanced',
         "options": {"format": "AGT#######", "blank_percentage": 0}},
    ]

    return pl.DataFrame(SyntheticDataCrafter(schema_listings).many(n).data)


# ─────────────────────────────────────────────────────────────────────────────
# Media & Streaming
# ─────────────────────────────────────────────────────────────────────────────


def gen_viewing_events(n):

    schema_viewing_events = [
        {"label": "event_id", "key_label": "character_sequence", "group": 'advanced',
         "options": {"format": "VE#######", "blank_percentage": 0}},
        {"label": "user_id", "key_label": "character_sequence", "group": 'advanced',
         "options": {"format": "USER#######", "blank_percentage": 0}},
        {"label": "content_id", "key_label": "character_sequence", "group": 'advanced',
         "options": {"format": "CNT#######", "blank_percentage": 0}},
        {"label": "content_type", "key_label": "custom_list", "group": 'basic',
         "options": {'custom_format': "MOVIE,SERIES,DOCUMENTARY,SPORTS,NEWS,MUSIC,PODCAST"}},
        {"label": "watch_duration_secs", "key_label": "number", "group": 'basic',
         "options": {'min': 0, 'max': 7200}},
        {"label": "event_timestamp", "key_label": "lambda",
            "group": 'advanced', "options": {'func': lambda:  rdatetime()}},
        {"label": "device_type", "key_label": "custom_list", "group": 'basic',
         "options": {'custom_format': "MOBILE,TABLET,TV,DESKTOP,CONSOLE"}},
        {"label": "completion_pct", "key_label": "number", "group": 'basic',
         "options": {'min': 0, 'max': 100}},
        {"label": "subscription_tier", "key_label": "custom_list", "group": 'basic',
         "options": {'custom_format': "FREE,BASIC,STANDARD,PREMIUM"}},
    ]

    return pl.DataFrame(SyntheticDataCrafter(schema_viewing_events).many(n).data)


# ─────────────────────────────────────────────────────────────────────────────
# Government
# ─────────────────────────────────────────────────────────────────────────────


def gen_permits(n):

    schema_permits = [
        {"label": "permit_ref", "key_label": "character_sequence", "group": 'advanced',
         "options": {"format": "PRM##########", "blank_percentage": 0}},
        {"label": "applicant_id", "key_label": "character_sequence", "group": 'advanced',
         "options": {"format": "APP########", "blank_percentage": 0}},
        {"label": "applicant_name", "key_label": "full_name", "group": 'personal',
         "options": {"blank_percentage": 0}},
        {"label": "permit_type", "key_label": "custom_list", "group": 'basic',
         "options": {'custom_format': "BUILDING,BUSINESS,FIRE_SAFETY,SANITARY,ELECTRICAL,MECHANICAL,ZONING"}},
        {"label": "permit_status", "key_label": "custom_list", "group": 'basic',
         "options": {'custom_format': "SUBMITTED,UNDER_REVIEW,APPROVED,REJECTED,EXPIRED,REVOKED"}},
        {"label": "application_date", "key_label": "datetime", "group": 'basic',
         "options": {'from_date': '01/01/2023', 'to_date': '12/31/2024', 'date_format': "yyyy-mm-dd"}},
        {"label": "approved_date", "key_label": "datetime", "group": 'basic',
         "options": {'from_date': '01/01/2023', 'to_date': '12/31/2024', 'date_format': "yyyy-mm-dd",
                     "blank_percentage": 0}},
        {"label": "expiry_date", "key_label": "datetime", "group": 'basic',
         "options": {'from_date': '01/01/2025', 'to_date': '12/31/2027', 'date_format': "yyyy-mm-dd"}},
        {"label": "fee_paid", "key_label": "number", "group": 'basic',
         "options": {'min': 500, 'max': 50000, 'decimals': 2}},
        {"label": "issuing_office", "key_label": "custom_list", "group": 'basic',
         "options": {'custom_format': ",".join([f"OFFICE{i:03d}" for i in range(1, 21)])}},
        {"label": "region", "key_label": "custom_list", "group": 'basic',
         "options": {'custom_format': "NCR,CAR,Region I,Region II,Region III,Region IV-A,Region V,Region VI,Region VII,Region VIII"}},
    ]

    return pl.DataFrame(SyntheticDataCrafter(schema_permits).many(n).data)


# ─────────────────────────────────────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────────────────────────────────────

SECTORS = {
    "health":         [("patients.csv",    gen_patients, lambda n: n//2),
                       ("claims.csv",      gen_claims, lambda n: n)],
    "ecomm":          [("orders.csv",      gen_orders, lambda n: n),
                       ("inventory.csv",   gen_inventory, lambda n: n//5)],
    "telco":          [("cdr.csv",         gen_cdr, lambda n: n*2),
                       ("subscribers.csv", gen_subscribers, lambda n: n//3)],
    "logistics":      [("shipments.csv",   gen_shipments, lambda n: n)],
    "hr":             [("employees.csv",   gen_employees, lambda n: n//5),
                       ("payroll_runs.csv", gen_payroll_runs, lambda n: n//2)],
    "retail_banking": [("pos_transactions.csv", gen_pos_transactions, lambda n: n)],
    "insurance":      [("claims.csv",      gen_insurance_claims, lambda n: n//3)],
    "energy":         [("meter_reads.csv", gen_meter_reads, lambda n: n*3)],
    "realestate":     [("listings.csv",    gen_listings, lambda n: n//4)],
    "media":          [("viewing_events.csv", gen_viewing_events, lambda n: n*5)],
    "government":     [("permits.csv",     gen_permits, lambda n: n//4)],
}


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Generate sample data for all 12 sectors")
    parser.add_argument("--rows", type=int, default=500,
                        help="Base row count (scales per sector)")
    args = parser.parse_args()
    print(
        f"Generating sample data for all 12 sectors (base={args.rows} rows)...\n")

    # Finance (use existing generator)
    import subprocess
    import sys
    subprocess.run([sys.executable, "scripts/generate_sample_data.py",
                    "--rows", str(args.rows)], check=True)

    # All other sectors
    for sector, datasets in SECTORS.items():
        for filename, generator, scale in datasets:
            n = max(10, scale(args.rows))
            path = f"data/{sector}/raw/{filename}"
            df = generator(n)
            write(path, df)

    print(f"\n✓ All sectors complete.")
    print("\nRun all pipelines:")
    print("  python -m etl run-domain --domain finance")
    print("  python -m etl run-domain --domain health")
    print("  python -m etl run-domain --domain ecomm")
    print("  python -m etl run-domain --domain telco")
    print("  python -m etl run-domain --domain logistics")
    print("  python -m etl run-domain --domain hr")
    print("  python -m etl run-domain --domain insurance")
    print("  python -m etl run-domain --domain energy")
    print("  python -m etl run-domain --domain realestate")
    print("  python -m etl run-domain --domain media")
    print("  python -m etl run-domain --domain government")
