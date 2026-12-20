"""Kloud Kart Module 5A: the raw-schema gate. READ-ONLY.

Checks every raw file BEFORE any job reads it, because Spark reading Parquet with an explicit
schema silently turns a missing or renamed column into nulls (the "silently wrong numbers"
that drill 2 tests).

For each file under the dataset root it decides:
  1. Location: does the path match a known source (clickstream/orders/reference/corrections)?
     Folder values (dates, year/month) must be real dates.
  2. Format: the Parquet footer (or CSV header) must match a known variant EXACTLY:
     no missing column, no unexpected column, no different type (and, for CSV, the same order).
  3. Values: rules taken from the profiling (event_type vocabulary, customer_id text form,
     no empty CSV fields, CSV numbers and dates parse). Bad values are COUNTED and SHOWN,
     never converted to null.
Then: every required source is present, and (optionally) the file list equals the manifest.

Exit codes (chosen so they cannot be confused with Python's own codes):
   0 = PASS          every file classified, no value issues
  10 = FAIL          file-level failure (unknown file/location, unreadable file, schema mismatch,
                     CSV row with the wrong number of fields, missing source, manifest mismatch):
                     the pipeline must STOP
  20 = VALUE_ISSUES  files are fine but some values break a rule: reported with counts and
                     examples; the caller decides (never silently dropped or nulled)
   3 = ERROR         the gate itself failed (unexpected exception); printed as "RESULT ERROR"
   2 = usage error   wrong command line (raised by argparse, before any check runs)
  Callers: treat any code other than 0 or 20 as STOP, and confirm the final "RESULT ..." line.
  Jobs can avoid exit codes altogether by calling run_gate(root, manifest) in-process.

Usage (inside the spark container; plain python, no Spark needed):
  python /home/jovyan/work/jobs/check_raw_schemas.py --dataset dev --manifest /home/jovyan/work/evidence/raw_dev_sha256.txt
  python /home/jovyan/work/jobs/check_raw_schemas.py --root /some/test/tree
"""

import argparse
import collections
import csv
import datetime as dt
import json
import os
import re
import sys

import pyarrow.parquet as pq

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from kk import config, schemas  # noqa: E402

MAX_EXAMPLES = 3
MAX_REPORTED = 50  # failures and value problems printed in the report (all are counted)
MAX_LISTED = 10  # extra or missing manifest files listed in the summary
INT32 = (-(2**31), 2**31 - 1)


# ---------------------------------------------------------------- value rules
def _is_int(s):
    """Whether s is a whole number that fits in a 32-bit integer."""
    return bool(re.fullmatch(r"-?[0-9]+", s)) and INT32[0] <= int(s) <= INT32[1]


def _is_decimal(s, precision_scale):
    """Whether s is a number that fits decimal(precision, scale)."""
    p, sc = precision_scale
    return bool(re.fullmatch(rf"-?[0-9]{{1,{p - sc}}}(\.[0-9]{{1,{sc}}})?", s))


def _is_datetime(s, fmt):
    """Whether s matches the date-time format exactly."""
    try:
        return dt.datetime.strptime(s, fmt).strftime(fmt) == s  # strict: no extra or missing characters
    except ValueError:
        return False


def check_value(rule, arg, value):
    """True if the value satisfies the rule. Values are the raw strings/objects; nothing is coerced."""
    if rule == "not_null":
        return value is not None
    if rule == "not_empty":
        return value is not None and value.strip() != ""
    if rule == "in_set":  # a null is NOT in the known vocabulary
        return value in arg
    if rule == "regex":  # a null does not match the known form
        return value is not None and bool(re.fullmatch(arg, value))
    if value is None or value == "":
        return True  # for CSV parse rules, emptiness is judged by the not_empty rule only
    if rule == "int":
        return _is_int(value)
    if rule == "decimal":
        return _is_decimal(value, arg)
    if rule in ("date", "datetime"):
        return _is_datetime(value, arg)
    raise ValueError(f"unknown rule {rule}")


# ---------------------------------------------------------------- per-file checks
def folder_values_ok(match):
    """None if every date or year/month in the path is a real date, else the reason."""
    for k, v in match.groupdict().items():
        if k in ("ingest_date", "export_date") and not _is_datetime(v, "%Y-%m-%d"):
            return f"folder value {k}={v} is not a real date"
    if "year" in match.groupdict():
        y, m = int(match["year"]), int(match["month"])
        if not (1 <= m <= 12 and 2000 <= y <= 2100):
            return f"folder value year={match['year']}/month={match['month']} is not a real month"
    return None


def diff_columns(expected: dict, found: dict):
    """(missing columns, unexpected columns, columns whose type differs) between a declared and a found format."""
    missing = [c for c in expected if c not in found]
    unexpected = [c for c in found if c not in expected]
    types = [(c, expected[c], found[c]) for c in expected if c in found and expected[c] != found[c]]
    return missing, unexpected, types


def describe(missing, unexpected, types, order=None):
    """One readable sentence for a format difference."""
    parts = []
    if missing:
        parts.append(f"missing column(s) {missing}")
    if unexpected:
        parts.append(f"unexpected column(s) {unexpected}")
    for c, e, f in types:
        parts.append(f"column {c!r}: expected type {e}, found {f}")
    if order:
        parts.append(f"column order differs: expected {order[0]}, found {order[1]}")
    return "; ".join(parts)


def check_parquet(path, candidates):
    """(variant, rows, None) if the footer matches one candidate exactly, else (None, rows, reason naming the closest)."""
    meta = pq.ParquetFile(path).metadata
    found = {f.name: str(f.type) for f in meta.schema.to_arrow_schema()}
    best = None
    for v in candidates:
        m, u, t = diff_columns(schemas.arrow_columns(v), found)
        if not (m or u or t):
            return v, meta.num_rows, None
        score = len(m) + len(u) + len(t)
        if best is None or score < best[0]:
            best = (score, v, describe(m, u, t))
    return None, meta.num_rows, f"does not match any known format; closest is {best[1].name}: {best[2]}"


def check_csv(path, v):
    """(variant, None) if the header matches the declared columns in order, else (None, reason)."""
    with open(path, newline="", encoding="utf-8") as fh:
        header = next(csv.reader(fh), [])
    expected = [c for c, _ in v.columns]
    if header == expected:
        return v, None
    m, u, _ = diff_columns(dict.fromkeys(expected), dict.fromkeys(header))
    order = None if (m or u) else (expected, header)
    return None, "header does not match the known format: " + describe(m, u, [], order)


def value_issues_parquet(path, v):
    """{(column, rule): [count, up to MAX_EXAMPLES examples]} for the variant's value rules; values are counted and shown, never changed."""
    cols = sorted({c for c, _, _ in v.value_rules})
    if not cols:
        return {}
    table = pq.read_table(path, columns=cols)
    issues = collections.defaultdict(lambda: [0, []])
    for col, rule, arg in v.value_rules:
        for val in table.column(col).to_pylist():
            if not check_value(rule, arg, val):
                rec = issues[(col, rule)]
                rec[0] += 1
                if len(rec[1]) < MAX_EXAMPLES:
                    rec[1].append(val)
    return issues


def value_issues_csv(path, v):
    """Value issues per (column, rule), row count, and rows with the wrong number of fields."""
    issues = collections.defaultdict(lambda: [0, []])
    bad_rows = [0, []]  # structural problem: reported as FAIL, not as a value issue
    names = [c for c, _ in v.columns]
    rows = 0
    with open(path, newline="", encoding="utf-8") as fh:
        reader = csv.reader(fh)
        next(reader, None)
        for line_no, rec in enumerate(reader, start=2):
            rows += 1
            if len(rec) != len(names):
                bad_rows[0] += 1
                if len(bad_rows[1]) < MAX_EXAMPLES:
                    bad_rows[1].append(f"line {line_no}: {len(rec)} fields")
                continue
            row = dict(zip(names, rec))
            for col, rule, arg in v.value_rules:
                if not check_value(rule, arg, row[col]):
                    r = issues[(col, rule)]
                    r[0] += 1
                    if len(r[1]) < MAX_EXAMPLES:
                        r[1].append(f"line {line_no}: {row[col]!r}")
    return issues, rows, bad_rows


# ---------------------------------------------------------------- gate
EXIT_CODES = {"PASS": 0, "FAIL": 10, "VALUE_ISSUES": 20}
EXIT_ERROR = 3


def run_gate(root, manifest=None, only=None):
    """Check every file under root (or only the given relative paths: a month run). Returns a result
    dict; never exits. Jobs can call this directly. With `only`, the manifest check is: every selected file is listed
    (the caller checks folder coverage, i.e. that every listed file of its folders was selected)."""
    root = str(root)
    if only is None:
        rels = sorted(os.path.relpath(os.path.join(d, f), root) for d, _, fs in os.walk(root) for f in fs)
    else:
        rels = sorted(only)
        missing_sel = [r for r in rels if not os.path.isfile(os.path.join(root, r))]
    failures, value_problems = [], []
    if only is not None:
        failures += [(r, "selected file is missing") for r in missing_sel]
        rels = [r for r in rels if r not in missing_sel]
    per_variant = collections.defaultdict(lambda: {"files": 0, "rows": 0})
    orders_dates = collections.defaultdict(list)
    sources_seen = set()

    for rel in rels:
        path = os.path.join(root, rel)
        cands = [(v, re.match(v.location, rel)) for v in schemas.VARIANTS]
        cands = [(v, m) for v, m in cands if m]
        if not cands:
            failures.append((rel, "unknown file or location (not a known raw source)"))
            continue
        bad_folder = folder_values_ok(cands[0][1])
        if bad_folder:
            failures.append((rel, bad_folder))
            continue
        variants = [v for v, _ in cands]
        try:
            if variants[0].fmt == "parquet":
                v, rows, err = check_parquet(path, variants)
            else:
                v, err = check_csv(path, variants[0])
                rows = None
        except Exception as e:  # unreadable / corrupt file
            failures.append((rel, f"unreadable: {type(e).__name__}: {e}"))
            continue
        if err:
            failures.append((rel, err))
            continue
        if v.fmt == "parquet":
            issues = value_issues_parquet(path, v)
        else:
            issues, rows, bad_rows = value_issues_csv(path, v)
            if bad_rows[0]:
                failures.append(
                    (
                        rel,
                        f"{bad_rows[0]} row(s) with the wrong number of fields "
                        f"(expected {len(v.columns)}), e.g. {bad_rows[1]}",
                    )
                )
                continue
        for (col, rule), (n, ex) in issues.items():
            value_problems.append((rel, v.name, col, rule, n, ex))
        per_variant[v.name]["files"] += 1
        per_variant[v.name]["rows"] += rows
        sources_seen.add(v.source)
        if v.source == "orders":
            orders_dates[v.name].append(cands[0][1]["export_date"])

    for s in schemas.REQUIRED_SOURCES:
        if s not in sources_seen:
            failures.append((f"<{s}>", "required source has no valid file"))

    manifest_info = None
    if manifest:
        with open(manifest) as fh:
            listed = sorted(line.split(None, 1)[1].strip().removeprefix("./") for line in fh if line.strip())
        extra = sorted(set(rels) - set(listed))
        missing = [] if only is not None else sorted(set(listed) - set(rels))
        manifest_info = {
            "manifest_files": len(listed),
            "found_files": len(rels),
            "extra": extra[:MAX_LISTED],
            "missing": missing[:MAX_LISTED],
        }
        if extra or missing:
            failures.append(
                ("<manifest>", f"file list differs from manifest: {len(extra)} extra, {len(missing)} missing")
            )

    status = "FAIL" if failures else ("VALUE_ISSUES" if value_problems else "PASS")
    return {
        "root": root,
        "scope": "all" if only is None else "selected",
        "status": status,
        "exit_code": EXIT_CODES[status],
        "files_found": len(rels),
        "classified": sum(x["files"] for x in per_variant.values()),
        "variants": dict(per_variant),
        "orders_dates": dict(orders_dates),
        "failures": failures,
        "value_problems": value_problems,
        "manifest": manifest_info,
    }


def print_report(r):
    """Print the gate result: files per variant, manifest comparison, failures and value problems, then RESULT."""
    print(f"Raw-schema gate | root {r['root']} | files found {r['files_found']} | classified {r['classified']}")
    for name in [v.name for v in schemas.VARIANTS]:
        if name in r["variants"]:
            x = r["variants"][name]
            extra = ""
            if name in r["orders_dates"]:
                ds = sorted(r["orders_dates"][name])
                extra = f" | export_date {ds[0]} .. {ds[-1]}"
            print(f"  {name:20s} files {x['files']:>6,} rows {x['rows']:>11,}{extra}")
    m = r["manifest"]
    if m:
        print(
            f"  manifest: {m['manifest_files']:,} listed, {m['found_files']:,} found, extra {m['extra']}, missing {m['missing']}"
        )
    for rel, msg in r["failures"][:MAX_REPORTED]:
        print(f"  FAIL {rel}: {msg}")
    if len(r["failures"]) > MAX_REPORTED:
        print(f"  ... {len(r['failures']) - MAX_REPORTED} more failures")
    for rel, vname, col, rule, n, ex in r["value_problems"][:MAX_REPORTED]:
        print(f"  VALUE {rel} [{vname}] column {col!r} rule {rule}: {n} value(s) break it, e.g. {ex}")
    print(f"RESULT {r['status']}")


# ---------------------------------------------------------------- command line
def main():
    """Command line: run the gate on a dataset or a root, print the report, exit with the gate's code."""
    ap = argparse.ArgumentParser(description="Raw-schema gate (read-only)")
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--dataset", choices=config.DATASETS)
    g.add_argument("--root", help="dataset root to check (e.g. a test copy)")
    ap.add_argument("--manifest", help="SHA-256 manifest whose file list must equal the files found")
    ap.add_argument("--json", help="write the summary as JSON to this path")
    args = ap.parse_args()  # a usage error exits here with code 2
    try:
        root = config.dataset_root(args.dataset) if args.dataset else os.path.abspath(args.root)
        r = run_gate(root, args.manifest)
        print_report(r)
        if args.json:
            with open(args.json, "w") as fh:
                json.dump(r, fh, indent=1, default=str)
    except Exception as e:  # the gate itself broke: never mistaken for PASS/FAIL/VALUE_ISSUES
        print(f"RESULT ERROR: {type(e).__name__}: {e}")
        sys.exit(EXIT_ERROR)
    sys.exit(r["exit_code"])


if __name__ == "__main__":
    main()
