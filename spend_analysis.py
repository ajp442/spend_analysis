#!/usr/bin/env python3
"""
Combine transaction history csv files from Citi, Discover, and Wells Fargo into
one normalized, categorized csv (out.csv).

Normalized columns: Date, Amount, Description, Account, Category
    Amount sign convention: money spent is positive, money in
    (payments, refunds, deposits) is negative.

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


def lookup(description, lookups):
    """
    Parameters :
        description (str): The description of the transaction we wish to find the category for.
        lookups (pandas.dataframe): A two column table with regular expressions and categories.

    Returns:
         category (str): The category description belongs to.

    >>> csv_string = '''
    ... regex,category
    ... ALDI,food
    ... AMAZING THREADS,merchandise
    ... '''
    >>> csv_string_io = StringIO(csv_string)
    >>> lookups_df = pd.read_csv(csv_string_io)
    >>> lookup("ALDI 72083 CRYSTAL MN", lookups_df)
    'food'

    >>> lookup("THE AMAZING THREADS INC", lookups_df)
    'merchandise'
    """
    for row in lookups.itertuples(index=False):
        if re.search(row.regex, description, re.IGNORECASE):
            return row.category
    return "unknown"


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

    Now we transform this into our normalized form.
    >>> print(normalize_citi(df).to_string())
             Date  Amount                               Description
    0  01/28/2023   14.52  BROOKLYN PARK PET HOSPITABROOKLYN PARKMN
    1  12/05/2022   -7.49      THE HOME DEPOT #2804 BROOKLYN PARKMN
    """
    df = dataframe.copy()
    # Debits (spending) are positive, credits (payments/refunds) are negative.
    # Reduce them into a single "Amount" column.
    df["Amount"] = to_amount(df["Debit"]) + to_amount(df["Credit"])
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

    Now we transform this into our normalized form.
    >>> print(normalize_discover(df).to_string())
             Date   Amount                                                      Description
    0  01/10/2022    27.03                                   THE HOME DEPOT #0509 AUSTIN TX
    1  01/11/2022 -1072.07  DIRECTPAY FULL BALANCE SEE DETAILS OF YOUR NEXT DIRECTPAY BELOW
    """
    df = dataframe.copy()
    df = df.rename(columns={"Trans. Date": "Date"})
    # Spending is already positive, payments/credits negative.
    df["Amount"] = to_amount(df["Amount"])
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

    Now we normalize. Wells Fargo reports spending as negative, so the sign is
    flipped to match the other banks. Check numbers are kept in the description.
    >>> print(normalize_wellsfargo(df).to_string())
             Date   Amount                        Description
    0  01/10/2023     7.24  Audible*8931J9V53 Amzn.com/billNJ
    1  01/09/2023   -15.75      AUTOMATIC PAYMENT - THANK YOU
    2  01/04/2023  6990.00                          CHECK 544
    """
    df = dataframe.copy()
    df = df.rename(columns={"DATE": "Date", "DESCRIPTION": "Description"})
    df["Amount"] = -to_amount(df["AMOUNT"])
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


def main():
    """
    The main entry point when this module is run as a script.
    """
    parser = argparse.ArgumentParser(
        description="Takes in transaction history from csv files and aggregates them into one csv called out.csv"
    )
    parser.add_argument("files", nargs="+", help="Citi, Discover, or Wells Fargo csv exports")
    args = parser.parse_args()

    lookup_df = pd.read_csv("spend_analysis.csv")

    transaction_dataframes = []

    for path in args.files:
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

    result = pd.concat(transaction_dataframes, ignore_index=True)
    result["Category"] = result["Description"].apply(lambda x: lookup(x, lookup_df))

    result.to_csv("out.csv", index=False)
    print(f"Wrote {len(result)} transactions to out.csv", file=sys.stderr)


if __name__ == "__main__":
    main()
