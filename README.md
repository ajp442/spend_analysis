# spend_analysis
Scripts for reading csv transaction history files from Wells Fargo, Citi, and
Discover, combining them into one categorized csv for cash-flow analysis in a
spreadsheet.

Requires Python 3 with pandas.

## Usage

    ./categorize.py ~/spend_analysis_data/*.csv      # write categorization rules
    ./spend_analysis.py ~/spend_analysis_data/*.csv  # write out.csv
    ./report.py                                      # write report.html from out.csv

Each csv's file name becomes its `Account` in the output, so give each account
its own file, e.g. `wellsfargo_checking.csv`, `wellsfargo_creditcard_spouse.csv`.

`spend_analysis.py -o path/to/file.csv` writes somewhere other than `out.csv`
in the current directory.

Your rules are personal, so they live outside the repo, in `rules.csv` in
your user config folder:

| System | Rules file |
|---|---|
| Linux, Mac | `~/.config/spend_analysis/rules.csv` |
| Windows | `%APPDATA%\spend_analysis\rules.csv` (e.g. `C:\Users\you\AppData\Roaming\...`) |

If `XDG_CONFIG_HOME` is set, `$XDG_CONFIG_HOME/spend_analysis/rules.csv` is
used instead. `categorize.py` creates the file on first run, and `--help` on
either script shows the path. Pass `--rules path/to/rules.csv` to use another
file.

### Windows

Run the scripts with `python` (or `py`), and list each csv file, since Command
Prompt and PowerShell do not expand `*.csv`:

    python categorize.py C:\data\citi.csv C:\data\discover.csv
    python spend_analysis.py C:\data\citi.csv C:\data\discover.csv

`categorize.py` works without extra packages, but Tab completion and editing
the suggested regex need `pip install pyreadline3`. Without it, press Enter to
accept the suggestion or type a new regex.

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

## report.py

Builds `report.html`, an interactive cash-flow and spending report, from
`out.csv`. Open it in any web browser. It is one self-contained file that loads nothing from the
internet, so your transactions stay on your computer, but the file contains
them: share it only with people who may see them.

    ./report.py                          # out.csv -> report.html
    ./report.py my_out.csv -o 2026.html

The **Cash flow** tab shows:

- Totals: income, spending, savings and net cash flow.
- Monthly cash flow: money in above the line, money out below, with net as a
  dot for each month. Hover over a month for its values, and click it to focus everything
  else on it.

The **Spending** tab shows:

- Monthly spending, each bar split by category. Your seven biggest categories
  get a color each; the rest are grouped as "Other categories", and
  uncategorized spending is gray.
- Spending by category, largest first, in the same colors. Click a category to
  see its merchants (its months stay highlighted above), and a merchant to see
  its transactions.

Both tabs list every transaction below, sortable by any column.

The date range, account and search box at the top apply to everything, and
each click adds a filter you can remove. Transfers between your own accounts
are left out of the charts and totals but listed in the transactions table.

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
transaction it matches leaves the list. Order and wording can be tidied by
editing the file directly.

## Tests

    python -m doctest -v spend_analysis.py categorize.py report.py
