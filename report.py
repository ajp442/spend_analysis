#!/usr/bin/env python3
"""
Build an interactive cash-flow report from out.csv (written by spend_analysis.py).

    ./report.py                      # reads out.csv, writes report.html
    ./report.py my_out.csv -o december.html

The report is one self-contained HTML file: open it in any browser. It loads
nothing from the internet, so your transactions never leave your computer, but
the file itself contains them, so share it only with people who may see them.

Can run pydoctest on this module with the following command:
python -m doctest -v report.py
"""

import argparse
import json
import os
import sys
from datetime import datetime

import pandas as pd

from categorize import merchant_key

TEMPLATE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "report_template.html")
PLACEHOLDER = "__REPORT_DATA__"
COLUMNS = ["Date", "Amount", "Type", "Category", "Description", "Account"]


def to_script_json(value):
    """
    JSON that is safe to place inside an HTML <script> element: characters that
    could end the element or start markup are written as unicode escapes.

    >>> to_script_json({"d": "</script><b>&"})
    '{"d": "\\\\u003c/script\\\\u003e\\\\u003cb\\\\u003e\\\\u0026"}'
    >>> json.loads(to_script_json({"d": "</script><b>&"}))
    {'d': '</script><b>&'}
    """
    text = json.dumps(value, ensure_ascii=False, separators=(", ", ": "))
    return text.replace("<", "\\u003c").replace(">", "\\u003e").replace("&", "\\u0026")


def build_report_data(transactions, source_name, generated):
    """
    The data embedded in the report: one row per transaction, with the merchant
    name the report groups by.

    >>> df = pd.DataFrame({"Date": ["2026-12-01"], "Amount": [-54.2], "Type": ["Expense"],
    ...                    "Category": ["groceries"], "Description": ["COSTCO WHSE #0648 MAPLE GROVE MN"],
    ...                    "Account": ["Citi"]})
    >>> build_report_data(df, "out.csv", "2026-12-11 14:00")["rows"]
    [['2026-12-01', -54.2, 'Expense', 'groceries', 'COSTCO WHSE #0648 MAPLE GROVE MN', 'Citi', 'COSTCO WHSE']]
    """
    df = transactions[COLUMNS].copy()
    df["Amount"] = df["Amount"].astype(float).round(2)
    df["Merchant"] = df["Description"].map(merchant_key)
    return {
        "columns": COLUMNS + ["Merchant"],
        "rows": df.astype(object).values.tolist(),
        "source": source_name,
        "generated": generated,
    }


def main():
    """
    The main entry point when this module is run as a script.
    """
    parser = argparse.ArgumentParser(description="Build an interactive HTML cash-flow report from out.csv.")
    parser.add_argument("input", nargs="?", default="out.csv", help="csv written by spend_analysis.py (default: %(default)s)")
    parser.add_argument("-o", "--output", default="report.html", help="html file to write (default: %(default)s)")
    args = parser.parse_args()

    if not os.path.exists(args.input):
        sys.exit(f"Error: {args.input} not found. Run spend_analysis.py first to create it.")
    transactions = pd.read_csv(args.input, dtype={"Description": str, "Category": str, "Type": str, "Account": str},
                               keep_default_na=False)
    missing = [column for column in COLUMNS if column not in transactions.columns]
    if missing:
        sys.exit(f"Error: {args.input} is missing columns {missing}. Re-run spend_analysis.py to regenerate it.")

    data = build_report_data(transactions, os.path.basename(args.input), datetime.now().strftime("%Y-%m-%d %H:%M"))
    with open(TEMPLATE, encoding="utf-8") as file:
        template = file.read()
    with open(args.output, "w", encoding="utf-8") as file:
        file.write(template.replace(PLACEHOLDER, to_script_json(data), 1))

    print(f"Wrote {args.output} ({len(transactions)} transactions). Open it in a web browser.", file=sys.stderr)


if __name__ == "__main__":
    main()
