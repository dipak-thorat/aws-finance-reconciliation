"""Shared input contract for the local runner and PySpark."""
import re
from datetime import datetime
from datetime import date

FIELDS = "transaction_id,account_id,business_date,currency,amount,status,kind,modified,seq".split(",")
KEYS = "transaction_id".split(",")
MONEY = "amount".split()
NUMBERS = MONEY + ['seq']
DIMS = {'accounts': ['account_id', 'customer_id'], 'customers': ['customer_id', 'segment']}


def normalize(raw):
    if set(raw) != set(FIELDS) or not all(isinstance(x, str) and x.strip() for x in raw.values()):
        raise ValueError("missing or extra fields")
    row = {k: v.strip() for k, v in raw.items()}
    stamp = datetime.strptime(row["modified"], "%Y-%m-%dT%H:%M:%SZ")
    if stamp.strftime("%Y-%m-%dT%H:%M:%SZ") != row["modified"]:
        raise ValueError("noncanonical UTC timestamp")
    if not re.fullmatch("[0-9]{1,12}", row["seq"]):
        raise ValueError("invalid sequence")
    row["seq"] = int(row["seq"])
    for name in MONEY:
        if not re.fullmatch(r"[0-9]{1,16}(?:[.][0-9]{1,2})?", row[name]):
            raise ValueError("invalid " + name)
        whole, _, fraction = row[name].partition(".")
        row[name] = int(whole) * 100 + int(fraction.ljust(2, "0"))
    if date.fromisoformat(row["business_date"]).isoformat() != row["business_date"]:
        raise ValueError("invalid date")
    if not re.fullmatch("[A-Z]{3}", row["currency"]):
        raise ValueError("invalid currency")
    if row["status"] not in {"SUCCESS", "FAILED", "PENDING"} or row["kind"] not in {"DEBIT", "CREDIT"}:
        raise ValueError("invalid status or type")
    return row
