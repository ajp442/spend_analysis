# spend_analysis
Scripts for reading csv transaction history files from Wells Fargo, Citi, and
Discover, combining them into one categorized csv for cash-flow analysis in a
spreadsheet.

Requires Python 3 with pandas.

## Usage

    ./categorize.py ~/spend_analysis_data/*.csv      # write categorization rules
    ./spend_analysis.py ~/spend_analysis_data/*.csv  # write out.csv

Both read your rules from `spend_analysis.csv` in the current directory; pass
`--rules path/to/rules.csv` to use another file. The rules file is personal, so
it is not part of the repo.

Each csv's file name becomes its `Account` in the output, so give each account
its own file, e.g. `wellsfargo_checking.csv`, `wellsfargo_creditcard_spouse.csv`.

## out.csv

| Column | Meaning |
|---|---|
| Date | `YYYY-MM-DD` |
| Amount | Money in (paychecks, refunds) is positive, money out is negative. |
| Type | `Income`, `Expense`, `Savings`, `Transfer`, or `Unknown` |
| Category | From your rules, or `unknown` |
| Description | The bank's description, on one line |
| Account | The input file's name |

Transfers move money between your own accounts, such as paying a credit card
from checking. Leave them out of totals, or card purchases are counted twice.

In a spreadsheet, a pivot table with Type as rows, Date (grouped by month) as
columns, and the sum of Amount as values gives monthly cash flow. Filter to
`Expense` with Category as rows for a spending breakdown.

## Rules file

A csv with a header row `regex,category,type`. The first rule whose regex
matches a transaction's description (ignoring case) sets its category and type.

    regex,category,type
    ^CITI AUTOPAY PAYMENT,card payment,Transfer
    AUTOPAY .*AUTO-PMT,card payment,Transfer
    ^DISCOVER E-PAYMENT,card payment,Transfer
    ^DIRECTPAY FULL BALANCE,card payment,Transfer
    ^WF Credit Card AUTO PAY,card payment,Transfer
    ^AUTOMATIC PAYMENT - THANK YOU,card payment,Transfer
    \bPAYROLL\b,paycheck,Income
    WHOLE ?F(OO)?DS,groceries,

- `type` is one of `Income`, `Expense`, `Savings`, `Transfer`; blank means
  `Expense`. Refunds from a merchant keep the merchant's type, so they reduce
  that category's spending.
- A transaction no rule matches is `Expense` if money went out and `Unknown`
  if money came in.
- Put card payment rules for both sides: the checking withdrawal and the
  matching payment credit on the card.

## categorize.py

Shows uncategorized transactions grouped by merchant, largest dollar amount
first. For each group:

- type a category (Tab completes ones you've used; `?` lists them), or press
  Enter to skip the group, or `q` to quit;
- for a new category, choose its type (Enter for Expense);
- accept the suggested regex with Enter, or edit it. Shortening it often
  covers a whole chain at once, e.g. `HY-VEE` instead of `HY-VEE NEW`.

Each rule is saved to the rules file as soon as you enter it, and every
transaction it matches leaves the list. The file is created if it does not
exist. Order and wording can be tidied by editing the file directly.

## Tests

    python -m doctest -v spend_analysis.py categorize.py
