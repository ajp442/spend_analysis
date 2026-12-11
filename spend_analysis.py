#!/usr/bin/env python3
"""
Combine transaction history csv files from Citi, Discover, and Wells Fargo into
one normalized, categorized csv (out.csv), ready for spreadsheet pivot tables.

Output columns: Date, Amount, Type, Category, Description, Account
    Date:   YYYY-MM-DD
    Amount: cash-flow sign convention: money in (paychecks, refunds) is
            positive, money out (purchases, payments) is negative.
    Type:   Income, Expense, Savings, Transfer, or Unknown. Transfers (such as
            paying off a credit card from checking) move money between your own
            accounts; leave them out of income and spending totals so card
            purchases are not counted twice.

Categories and types come from a rules csv (regex,category,type); see
default_rules_path for where it lives unless --rules names another file.
The first rule whose regex matches the description wins. A rule with a blank
type is an Expense. A transaction no rule matches is an Expense if money went
out, and Unknown if money came in.

Can run pydoctest on this module with the following command:
python -m doctest -v spend_analysis.py
"""

import argparse
import os
import re
import sys
from io import StringIO  # noqa: F401 # pylint: disable=W0611

import pandas as pd

NORMALIZED_COLUMNS = ["Date", "Amount", "Description"]
OUTPUT_COLUMNS = ["Date", "Amount", "Type", "Category", "Description", "Account"]
TYPES = {"Income", "Expense", "Savings", "Transfer"}


def default_rules_path():
    """
    Where the rules file lives unless --rules names another file:
        $XDG_CONFIG_HOME/spend_analysis/rules.csv, if XDG_CONFIG_HOME is set;
        %APPDATA%\\spend_analysis\\rules.csv on Windows;
        ~/.config/spend_analysis/rules.csv otherwise.
    """
    if os.environ.get("XDG_CONFIG_HOME"):
        base = os.environ["XDG_CONFIG_HOME"]
    elif os.name == "nt" and os.environ.get("APPDATA"):
        base = os.environ["APPDATA"]
    else:
        base = os.path.join(os.path.expanduser("~"), ".config")
    return os.path.join(base, "spend_analysis", "rules.csv")


def load_rules(path_or_buffer):
    """
    Read the regex,category,type rules file, checking every type is a known one.

    >>> rules = load_rules(StringIO('''regex,category,type
    ... PAYROLL,paycheck,Income
    ... ALDI,food,
    ... '''))
    >>> rules.values.tolist()
    [['PAYROLL', 'paycheck', 'Income'], ['ALDI', 'food', '']]

    >>> load_rules(StringIO('''regex,category,type
    ... PAYROLL,paycheck,Incom
    ... '''))
    Traceback (most recent call last):
    ...
    ValueError: Unknown type 'Incom' for regex 'PAYROLL'; use one of: Expense, Income, Savings, Transfer (or leave blank for Expense)
    """
    rules = pd.read_csv(path_or_buffer, dtype=str, keep_default_na=False)
    for row in rules.itertuples(index=False):
        if row.type and row.type not in TYPES:
            raise ValueError(
                f"Unknown type {row.type!r} for regex {row.regex!r}; use one of: "
                f"{', '.join(sorted(TYPES))} (or leave blank for Expense)"
            )
    return rules


def classify(description, amount, rules):
    """
    Parameters :
        description (str): The description of the transaction.
        amount (float): The transaction amount; negative means money went out.
        rules (pandas.dataframe): regex, category, type table from load_rules.

    Returns:
         (category, type) for the transaction.

    >>> rules = load_rules(StringIO('''regex,category,type
    ... DISCOVER E-PAYMENT,card payment,Transfer
    ... ALDI,food,
    ... '''))
    >>> classify("DISCOVER E-PAYMENT 261207 3002", -1072.07, rules)
    ('card payment', 'Transfer')

    A rule with a blank type is an Expense, even for a refund.
    >>> classify("ALDI 72083 CRYSTAL MN", -40.00, rules)
    ('food', 'Expense')
    >>> classify("ALDI 72083 CRYSTAL MN", 5.00, rules)
    ('food', 'Expense')

    With no matching rule, money out is an Expense and money in is Unknown.
    >>> classify("THE AMAZING THREADS INC", -25.00, rules)
    ('unknown', 'Expense')
    >>> classify("ZELLE FROM SOMEONE", 100.00, rules)
    ('unknown', 'Unknown')
    """
    for row in rules.itertuples(index=False):
        if re.search(row.regex, description, re.IGNORECASE):
            return row.category, row.type or "Expense"
    return "unknown", "Expense" if amount < 0 else "Unknown"


def to_amount(series):
    """
    Convert a column of money values to floats, tolerating thousands separators.

    >>> to_amount(pd.Series(["1,500.08", "-3.48", None])).tolist()
    [1500.08, -3.48, 0.0]
    """
    cleaned = series.astype("string").str.replace(",", "", regex=False)
    return pd.to_numeric(cleaned).fillna(0.0).astype(float)


def clean_description(series):
    """
    Collapse newlines and runs of whitespace so each description is one tidy line.

    >>> clean_description(pd.Series(["AMAZON.COM*815RV1183 AMZN.COM/BILLWA\\n59WZOYDI4QO",
    ...                              "PURCHASE      AUTHORIZED ON   12/05"])).tolist()
    ['AMAZON.COM*815RV1183 AMZN.COM/BILLWA 59WZOYDI4QO', 'PURCHASE AUTHORIZED ON 12/05']
    """
    return series.astype("string").str.replace(r"\s+", " ", regex=True).str.strip()


def normalize_citi(dataframe):
    """
    Example citi csv that we read in.
    >>> csv_string = '''Status,Date,Description,Debit,Credit,Member Name
    ... Cleared,01/28/2023,BROOKLYN PARK PET HOSPITABROOKLYN PARKMN,14.52,,BOB JHONES
    ... Cleared,12/05/2022,THE HOME DEPOT #2804 BROOKLYN PARKMN,,-7.49,JILL JHONES
    ... '''
    >>> df = pd.read_csv(StringIO(csv_string))

    Now we transform this into our normalized form. Citi reports debits
    (purchases) as positive, so the sign is flipped to make money out negative.
    >>> print(normalize_citi(df).to_string())
             Date  Amount                               Description
    0  01/28/2023  -14.52  BROOKLYN PARK PET HOSPITABROOKLYN PARKMN
    1  12/05/2022    7.49      THE HOME DEPOT #2804 BROOKLYN PARKMN
    """
    df = dataframe.copy()
    # Reduce the Debit and Credit columns into a single "Amount" column.
    df["Amount"] = -(to_amount(df["Debit"]) + to_amount(df["Credit"]))
    df["Description"] = clean_description(df["Description"])
    return df[NORMALIZED_COLUMNS]


def normalize_discover(dataframe):
    """
    Example discover csv that we read in. Discover may wrap descriptions across
    several lines and uses thousands separators in amounts.
    >>> csv_string = '''Trans. Date,Description,Amount,Category
    ... 01/10/2022,"THE HOME DEPOT #0509 AUSTIN TX",27.03,"Home Improvement"
    ... 01/11/2022,"DIRECTPAY FULL BALANCE
    ... SEE DETAILS OF YOUR NEXT DIRECTPAY BELOW","-1,072.07",Payments and Credits
    ... '''
    >>> df = pd.read_csv(StringIO(csv_string))

    Now we transform this into our normalized form. Discover reports purchases
    as positive, so the sign is flipped to make money out negative.
    >>> print(normalize_discover(df).to_string())
             Date   Amount                                                      Description
    0  01/10/2022   -27.03                                   THE HOME DEPOT #0509 AUSTIN TX
    1  01/11/2022  1072.07  DIRECTPAY FULL BALANCE SEE DETAILS OF YOUR NEXT DIRECTPAY BELOW
    """
    df = dataframe.copy()
    df = df.rename(columns={"Trans. Date": "Date"})
    df["Amount"] = -to_amount(df["Amount"])
    df["Description"] = clean_description(df["Description"])
    return df[NORMALIZED_COLUMNS]


def normalize_wellsfargo(dataframe):
    """
    Example wells fargo csv (checking or credit card) that we read in.
    >>> csv_string = '''"DATE","DESCRIPTION","AMOUNT","CHECK #","STATUS"
    ... "01/10/2023","Audible*8931J9V53 Amzn.com/billNJ","-7.24",,"Posted"
    ... "01/09/2023","AUTOMATIC PAYMENT - THANK YOU","15.75",,"Posted"
    ... "01/04/2023","CHECK","-6990.00","544","Posted"
    ... '''
    >>> df = pd.read_csv(StringIO(csv_string))

    Now we normalize. Wells Fargo already reports money out as negative.
    Check numbers are kept in the description.
    >>> print(normalize_wellsfargo(df).to_string())
             Date   Amount                        Description
    0  01/10/2023    -7.24  Audible*8931J9V53 Amzn.com/billNJ
    1  01/09/2023    15.75      AUTOMATIC PAYMENT - THANK YOU
    2  01/04/2023 -6990.00                          CHECK 544
    """
    df = dataframe.copy()
    df = df.rename(columns={"DATE": "Date", "DESCRIPTION": "Description"})
    df["Amount"] = to_amount(df["AMOUNT"])
    description = clean_description(df["Description"])
    check_number = pd.to_numeric(df["CHECK #"], errors="coerce").astype("Int64")
    has_check = check_number.notna()
    description[has_check] = description[has_check] + " " + check_number[has_check].astype("string")
    df["Description"] = description
    return df[NORMALIZED_COLUMNS]


# Each known format, identified by the columns in its header row.
FORMATS = [
    ("Citi", {"Status", "Date", "Description", "Debit", "Credit"}, normalize_citi),
    ("Discover", {"Trans. Date", "Description", "Amount"}, normalize_discover),
    ("Wells Fargo", {"DATE", "DESCRIPTION", "AMOUNT", "CHECK #"}, normalize_wellsfargo),
]


def detect_format(columns):
    """
    Return (name, normalize_function) for a header, or (None, None) if unknown.

    >>> detect_format(["Trans. Date", "Description", "Amount", "Category"])[0]
    'Discover'
    >>> detect_format(["DATE", "DESCRIPTION", "AMOUNT", "CHECK #", "STATUS"])[0]
    'Wells Fargo'
    >>> detect_format(["foo", "bar"])
    (None, None)
    """
    present = {str(c).strip() for c in columns}
    for name, required, normalize in FORMATS:
        if required <= present:
            return name, normalize
    return None, None


def finalize(transactions, rules):
    """
    Sort by date, add Type and Category, and put columns in output order.

    >>> rules = load_rules(StringIO('''regex,category,type
    ... PAYROLL,paycheck,Income
    ... '''))
    >>> df = pd.DataFrame({"Date": ["12/09/2026", "11/28/2026"], "Amount": [-99.82, 2500.0],
    ...                    "Description": ["APPLE.COM/BILL", "ACME PAYROLL"], "Account": ["Citi", "Checking"]})
    >>> print(finalize(df, rules).to_string())
             Date   Amount     Type  Category     Description   Account
    0  2026-11-28  2500.00   Income  paycheck    ACME PAYROLL  Checking
    1  2026-12-09   -99.82  Expense   unknown  APPLE.COM/BILL      Citi
    """
    df = transactions.copy()
    dates = pd.to_datetime(df["Date"], format="%m/%d/%Y")
    df["Date"] = dates.dt.strftime("%Y-%m-%d")
    classified = [classify(d, a, rules) for d, a in zip(df["Description"], df["Amount"])]
    df["Category"] = [category for category, _ in classified]
    df["Type"] = [type_ for _, type_ in classified]
    df = df.sort_values("Date", kind="stable", ignore_index=True)
    return df[OUTPUT_COLUMNS]


def load_transactions(paths):
    """
    Read and normalize each bank csv, returning one dataframe with
    Date, Amount, Description and Account columns. Exits if none can be read.
    """
    transaction_dataframes = []

    for path in paths:
        # utf-8-sig strips the byte order mark Discover puts at the start of its file.
        df = pd.read_csv(path, encoding="utf-8-sig")
        name, normalize = detect_format(df.columns)
        if normalize is None:
            print("Error: Unknown format from", path, "columns:", list(df.columns), file=sys.stderr)
            continue
        df = normalize(df)
        df["Account"] = os.path.splitext(os.path.basename(path))[0]
        print(f"{path}: {name}, {len(df)} transactions", file=sys.stderr)
        transaction_dataframes.append(df)

    if not transaction_dataframes:
        sys.exit("Error: no files could be read.")

    return pd.concat(transaction_dataframes, ignore_index=True)


def load_rules_or_exit(path):
    """
    Load the rules file for a command line tool, exiting with a helpful message on problems.
    """
    if not os.path.exists(path):
        sys.exit(f"Error: rules file {path} not found. Run categorize.py to create it, or see README.md.")
    try:
        return load_rules(path)
    except ValueError as error:
        sys.exit(f"Error in {path}: {error}")


def main():
    """
    The main entry point when this module is run as a script.
    """
    parser = argparse.ArgumentParser(
        description="Combine transaction history csv files into one categorized csv."
    )
    parser.add_argument("files", nargs="+", help="Citi, Discover, or Wells Fargo csv exports")
    parser.add_argument("--rules", default=default_rules_path(), help="categorization rules csv (default: %(default)s)")
    parser.add_argument("-o", "--output", default="out.csv", help="csv file to write (default: %(default)s)")
    args = parser.parse_args()

    rules = load_rules_or_exit(args.rules)
    result = finalize(load_transactions(args.files), rules)
    result.to_csv(args.output, index=False)

    print(f"Wrote {len(result)} transactions to {args.output}", file=sys.stderr)
    print(result.groupby("Type")["Amount"].agg(["count", "sum"]).round(2).to_string(), file=sys.stderr)


if __name__ == "__main__":
    main()
