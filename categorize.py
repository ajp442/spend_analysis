#!/usr/bin/env python3
"""
Interactively write categorization rules for transactions no rule matches yet.

Uncategorized transactions are grouped by merchant and shown largest dollar
amount first. For each group, type a category (Tab completes existing ones)
and accept or edit the suggested regex. Each rule is appended to the rules
file immediately, so quitting at any point loses nothing, and every later
group the new rule also matches drops out of the list.

    ./categorize.py ~/spend_analysis_data/*.csv

Can run pydoctest on this module with the following command:
python -m doctest -v categorize.py
"""

import argparse
import csv
import os
import re
import sys

import spend_analysis as sa

try:
    import readline
except ImportError:  # Windows without pyreadline: no editing or completion.
    readline = None

SAMPLE_COUNT = 5
# Words that don't help identify a merchant, so they don't count toward the two-word key.
FILLER_WORDS = {"FROM", "THE", "AND"}
# Wells Fargo debit card transactions start with this before the merchant name.
DEBIT_PREFIX = re.compile(r"^(PURCHASE|PURCHASE RETURN|RECURRING PAYMENT) AUTHORIZED ON \d\d/\d\d ", re.IGNORECASE)
TYPE_SHORTCUTS = {"e": "Expense", "i": "Income", "s": "Savings", "t": "Transfer"}


def merchant_key(description):
    """
    A short name for the merchant, used to group similar transactions.
    Keeps up to two meaningful words, stopping at store numbers and reference ids.

    >>> merchant_key("TARGET T-1069 MADISON WI")
    'TARGET'
    >>> merchant_key("COSTCO WHSE #0648 MAPLE GROVE MN")
    'COSTCO WHSE'
    >>> merchant_key("AMAZON MKTPL*J58122YG3 AMZN.COM/BILLWA 59WZOYDI4QO")
    'AMAZON MKTPL'
    >>> merchant_key("AMAZON.COM*512RO8T11 AMZN.COM/BILLWA")
    'AMAZON.COM'
    >>> merchant_key("PAYPAL *APPLE.COM/BILL 888-221-1161 CA")
    'PAYPAL *APPLE.COM/BILL'
    >>> merchant_key("SQ *DOUBLE DOG KOMBUCHA Minneapolis MN")
    'SQ *DOUBLE DOG'
    >>> merchant_key("ZELLE FROM RITZMAN JAMES ON 06/23 REF # WFCT12BMDG8W")
    'ZELLE FROM RITZMAN'
    >>> merchant_key("PURCHASE AUTHORIZED ON 12/05 SQ *METRO DEAF SCH St Paul MN S386339580513340 CARD 5506")
    'SQ *METRO DEAF'
    >>> merchant_key("CHECK 545")
    'CHECK'
    >>> merchant_key("BP#1667700NEW SUPERETTE BROOKLYN PARKMN")
    'BP'
    >>> merchant_key("7-ELEVEN 41234 AUSTIN TX")
    '7-ELEVEN'
    """
    tokens = DEBIT_PREFIX.sub("", description.strip()).split()
    kept = []
    words = 0
    for token in tokens:
        head, star, tail = token.partition("*")
        if star and head and re.search(r"\d", tail):
            # "MKTPL*J58122YG3": keep the name, drop the order id, and stop.
            kept.append(head)
            break
        if re.search(r"[\d#]", token):
            # "BP#1667700NEW" as the first word: keep its leading letters.
            leading = re.match(r"[A-Za-z][A-Za-z&'.-]*?(?=[\d#])", token)
            if not kept and leading:
                kept.append(leading.group(0))
            break
        kept.append(token)
        if len(token) > 2 and token.upper() not in FILLER_WORDS:
            words += 1
            if words == 2:
                break
    if not kept:
        kept = tokens[:1]
    return " ".join(kept).upper()


def suggest_regex(key):
    """
    Escape the characters in a merchant key that mean something in a regex.

    >>> suggest_regex("PAYPAL *APPLE.COM/BILL")
    'PAYPAL \\\\*APPLE\\\\.COM/BILL'
    >>> suggest_regex("COSTCO WHSE")
    'COSTCO WHSE'
    """
    return re.sub(r"([.^$*+?{}\[\]\\|()])", r"\\\1", key)


def append_rule(path, regex, category, type_):
    """
    Append one rule to the rules file, quoting fields as csv needs.
    """
    with open(path, encoding="utf-8") as file:
        text = file.read()
    with open(path, "a", encoding="utf-8", newline="") as file:
        if text and not text.endswith("\n"):
            file.write("\n")
        csv.writer(file, lineterminator="\n").writerow([regex, category, type_])


def ask(prompt, prefill="", completions=None):
    """
    Read a line from the user, optionally pre-filled for editing and with Tab completion.
    Raises EOFError on Ctrl-D and KeyboardInterrupt on Ctrl-C.
    """
    if readline is None:
        return input(prompt).strip()
    options = sorted(completions or [])

    def complete(text, state):
        matches = [option for option in options if option.startswith(text)]
        return matches[state] if state < len(matches) else None

    readline.set_completer(complete if options else None)
    if prefill:
        readline.set_startup_hook(lambda: readline.insert_text(prefill))
    try:
        return input(prompt).strip()
    finally:
        readline.set_startup_hook()
        readline.set_completer(None)


def setup_readline():
    """
    Complete whole category names (which may contain spaces) with Tab.
    """
    if readline is None:
        return
    readline.set_completer_delims("")
    if "libedit" in (readline.__doc__ or ""):  # macOS
        readline.parse_and_bind("bind ^I rl_complete")
    else:
        readline.parse_and_bind("tab: complete")


def show_group(key, group, position, unknown):
    """
    Print a group's summary and a few sample transactions.
    """
    total = group["Amount"].sum()
    print()
    print(f"-- {position} -- {len(unknown)} uncategorized transactions, "
          f"${unknown['Amount'].abs().sum():,.2f} moved, {unknown['Key'].nunique()} merchants left")
    print(f"   {key}: {len(group)} transactions, net ${total:,.2f}")
    samples = group.drop_duplicates("Description").sort_values("Date", ascending=False).head(SAMPLE_COUNT)
    for row in samples.itertuples(index=False):
        print(f"     {row.Date} {row.Amount:>10,.2f}  {row.Description[:70]:<70}  {row.Account}")
    others = group["Description"].nunique() - len(samples)
    if others > 0:
        print(f"     ... and {others} more distinct descriptions")


def ask_category(category_types):
    """
    Ask for a category. Returns the category, "" to skip, or None to quit.
    """
    while True:
        answer = ask("category (Enter skip, ? list, q quit): ", completions=category_types)
        if answer == "?":
            for category in sorted(category_types):
                print(f"     {category} ({category_types[category]})")
            continue
        if answer.lower() == "q":
            return None
        return answer


def ask_type(category):
    """
    Ask for the type of a category that isn't in the rules file yet.
    """
    while True:
        answer = ask(f"type for new category '{category}' ([e]xpense, [i]ncome, [s]avings, [t]ransfer) [e]: ")
        type_ = TYPES_BY_ANSWER.get(answer.lower() or "e")
        if type_:
            return type_
        print("     please answer e, i, s or t")


TYPES_BY_ANSWER = {**TYPE_SHORTCUTS, **{name.lower(): name for name in TYPE_SHORTCUTS.values()}}


def ask_regex(key, group, unknown):
    """
    Ask for the rule's regex, pre-filled with a suggestion. It must match at least
    one transaction in the group being categorized. Returns (regex, mask of
    matching rows in unknown).
    """
    suggestion = suggest_regex(key)
    while True:
        answer = ask("regex (Enter accepts): ", prefill=suggestion) or suggestion
        try:
            pattern = re.compile(answer, re.IGNORECASE)
        except re.error as error:
            print(f"     invalid regex: {error}")
            suggestion = answer
            continue
        mask = unknown["Description"].map(lambda description: bool(pattern.search(description)))
        in_group = mask[group.index].sum()
        if not in_group:
            print(f"     that regex matches none of the {key} transactions; try again")
            suggestion = answer
            continue
        elsewhere = mask.sum() - in_group
        if in_group < len(group) or elsewhere:
            print(f"     matches {in_group} of {len(group)} in this group and {elsewhere} other uncategorized transactions")
        return answer, mask


def category_types_from(rules):
    """
    Map each category already in the rules to its type (blank means Expense).
    """
    category_types = {}
    for row in rules.itertuples(index=False):
        category_types.setdefault(row.category, row.type or "Expense")
    return category_types


def main():
    """
    The main entry point when this module is run as a script.
    """
    parser = argparse.ArgumentParser(description="Interactively write categorization rules for uncategorized transactions.")
    parser.add_argument("files", nargs="+", help="Citi, Discover, or Wells Fargo csv exports")
    parser.add_argument("--rules", default=sa.default_rules_path(),
                        help="categorization rules csv to append to, created if missing (default: %(default)s)")
    args = parser.parse_args()

    if not os.path.exists(args.rules):
        os.makedirs(os.path.dirname(os.path.abspath(args.rules)), exist_ok=True)
        with open(args.rules, "w", encoding="utf-8") as file:
            file.write("regex,category,type\n")
        print(f"Created {args.rules}", file=sys.stderr)

    rules = sa.load_rules_or_exit(args.rules)
    print(f"Rules: {args.rules}", file=sys.stderr)
    transactions = sa.finalize(sa.load_transactions(args.files), rules)
    unknown = transactions[transactions["Category"] == "unknown"].copy()
    unknown["Key"] = unknown["Description"].map(merchant_key)
    category_types = category_types_from(rules)

    setup_readline()
    skipped = set()
    added = 0
    print("\nTab completes category names. A new rule covers every transaction its regex matches.")

    try:
        while True:
            remaining = unknown[~unknown["Key"].isin(skipped)]
            if remaining.empty:
                print("\nNothing left to categorize.")
                break
            sizes = remaining.groupby("Key")["Amount"].apply(lambda amounts: amounts.abs().sum())
            key = sizes.sort_values(ascending=False, kind="stable").index[0]
            group = remaining[remaining["Key"] == key]
            show_group(key, group, f"rule {added + 1}", unknown)

            category = ask_category(category_types)
            if category is None:
                break
            if not category:
                skipped.add(key)
                continue
            if "," in category or '"' in category:
                print("     categories can't contain commas or quotes; try again")
                continue
            type_ = category_types.get(category) or ask_type(category)
            regex, mask = ask_regex(key, group, unknown)

            append_rule(args.rules, regex, category, type_)
            category_types[category] = type_
            added += 1
            matched = unknown[mask]
            print(f"     added: {regex} -> {category} ({type_}); "
                  f"categorizes {len(matched)} transactions (${matched['Amount'].abs().sum():,.2f})")
            unknown = unknown[~mask]
    except (EOFError, KeyboardInterrupt):
        print()

    print(f"Added {added} rules to {args.rules}. {len(unknown)} transactions are still uncategorized.")


if __name__ == "__main__":
    main()
