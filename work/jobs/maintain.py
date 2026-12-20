"""Kloud Kart Module 5A: the table-maintenance job. It WRITES, so it runs through the launcher only:

    python /home/jovyan/work/jobs/launch.py /home/jovyan/work/jobs/maintain.py [--namespace kk|probe] [--apply]
           [--retain-days 7] [--orphan-days 3] [--tables events,order_lines,...]

Without --apply it is a DRY RUN: it changes nothing and reports what each step would do.
With --apply, for every table (in this order):
 1. compact small data files within each partition  (rewrite_data_files, binpack; a partition is rewritten only when it
    holds at least MIN_INPUT_FILES files smaller than the target, so healthy monthly files are left alone). Not
    destructive: the old files stay referenced by older snapshots until step 3 expires them.
    SKIPPED for a table that still holds files written under an OLDER partition spec (events after ADR-004's evolution):
    Iceberg's compaction always rewrites such files into the current spec, whatever their size, which would rewrite
    the monthly history into daily files (seen once on lake.kk, 2026-12-16, and rolled back: task93_output.txt, Step D). --migrate-layout
    allows it deliberately.
 2. rewrite manifests (rewrite_manifests): fewer, larger metadata files; data untouched.
 3. expire snapshots older than --retain-days, always keeping the newest RETAIN_LAST and every snapshot a TAG or branch
    references (tags have no max age: history_build_20261216, pre_step_c_..., pre_corrections_...). PERMANENT: time
    travel to an expired, untagged snapshot is no longer possible, and data files only those snapshots used are deleted.
 4. remove orphan files older than --orphan-days: files in the table folder that no snapshot references (left by a
    killed write; runbook §5). PERMANENT. The age floor protects the files of a write in progress; the writer lock
    already prevents a concurrent launcher write. Floor: 1 day (Iceberg's own minimum).
Checks (any failure -> exit 11, and the job stops there: the tables after it are not touched): current data of every
table unchanged (row count + an order-independent checksum of all columns), every tag still points to the same snapshot and is readable, every data file of the current snapshot
exists on disk. Run ids: with --apply the job sets the session property spark.sql.iceberg.snapshot-property.run_id.
Maintenance commits do not reliably carry that run_id (task93_output.txt, Step D), and expire_snapshots and
remove_orphan_files create no snapshot: trace a maintenance run through the launcher's run record and log.
Design: ADR-004 (why daily partitions need compaction); runbook §5."""

import argparse
import datetime as dt
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from kk import config  # noqa: E402
from kk.spark import get_spark  # noqa: E402

TABLES = (
    "products",
    "promotions",
    "correction_list",
    "order_line_exports",
    "order_lines",
    "rejected_rows",
    "events",
    "promotion_performance",
    "pipeline_runs",
    "reconciliation_log",
)
MIN_INPUT_FILES = 5  # Iceberg's default: compact a partition only when it has at least 5 undersized files
TARGET_FILE_BYTES = 128 * 1024 * 1024  # 128 MB: our largest partition (a month of events, ~80 MB) fits in one file
RETAIN_LAST = 5  # never expire the 5 newest snapshots of a table
MIN_FILE_SIZE_RATIO = 0.75  # Iceberg's default: a file under 75 % of the target size counts as undersized
EXIT_CHECK = config.EXIT_DATA_CHECK


def say(*parts):
    """Print one progress line, prefixed so the launcher log can be searched by job."""
    print("[maintain]", *parts, flush=True)


def main():
    """Dry run or apply maintenance to each table in turn; stop at the first failed check (exit 11)."""
    ap = argparse.ArgumentParser(description="Iceberg table maintenance (through launch.py only)")
    ap.add_argument("--namespace", default=config.NAMESPACE, choices=config.NAMESPACES_ALLOWED)
    ap.add_argument("--apply", action="store_true", help="make the changes (default: dry run)")
    ap.add_argument("--retain-days", type=float, default=7.0)
    ap.add_argument("--orphan-days", type=float, default=3.0)
    ap.add_argument("--tables", default=",".join(TABLES))
    ap.add_argument(
        "--migrate-layout",
        action="store_true",
        help="allow compaction to rewrite files of an older partition spec into the current one",
    )
    args = ap.parse_args()
    floor = 1.0  # Iceberg refuses remove_orphan_files with an interval under 24 h, even as a dry run
    if args.orphan_days < floor or args.retain_days < 0:
        ap.error(f"--orphan-days must be >= {floor} for {args.namespace}; --retain-days >= 0")
    tables = [t for t in args.tables.split(",") if t]
    if [t for t in tables if t not in TABLES]:
        ap.error(f"unknown table(s): {[t for t in tables if t not in TABLES]}")
    run_id = os.environ.get(config.ENV_RUN_ID)
    spark = get_spark("kk-maintain", write=True)

    def q(sql):
        """Run a SQL statement and return all rows."""
        return spark.sql(sql).collect()

    now = q("SELECT current_timestamp() t")[0].t
    cut_snap, cut_orphan = now - dt.timedelta(days=args.retain_days), now - dt.timedelta(days=args.orphan_days)
    say(
        f"run {run_id}: {'APPLY' if args.apply else 'DRY RUN (nothing is changed)'} on lake.{args.namespace}, {len(tables)} tables; "
        f"expire snapshots before {cut_snap:%Y-%m-%d %H:%M} (keep newest {RETAIN_LAST} and all tagged); orphan files older than "
        f"{cut_orphan:%Y-%m-%d %H:%M}; compaction: partitions with >= {MIN_INPUT_FILES} files under {TARGET_FILE_BYTES >> 20} MB"
    )
    bad = []
    if args.apply:
        spark.conf.set("spark.sql.iceberg.snapshot-property.run_id", run_id)
    try:
        for t in tables:
            full, ident = f"{config.CATALOG}.{args.namespace}.{t}", f"{args.namespace}.{t}"
            cols = [f.name for f in spark.table(full).schema.fields]
            # decimal(38,0): a sum of 64-bit hashes overflows bigint
            fp_sql = f"SELECT count(*) n, coalesce(sum(CAST(xxhash64({', '.join('`' + c + '`' for c in cols)}) AS DECIMAL(38,0))), 0) h FROM {full}"
            fp0 = tuple(q(fp_sql)[0])
            tags0 = {r.name: r.snapshot_id for r in q(f"SELECT name, snapshot_id FROM {full}.refs WHERE type = 'TAG'")}
            f0 = q(f"SELECT count(*) n, coalesce(sum(file_size_in_bytes), 0) b FROM {full}.files")[0]
            snaps = q(f"SELECT snapshot_id, committed_at FROM {full}.snapshots ORDER BY committed_at DESC")
            refd = {r.snapshot_id for r in q(f"SELECT snapshot_id FROM {full}.refs")}
            keep = {s.snapshot_id for s in snaps[:RETAIN_LAST]} | refd
            would_expire = [s for s in snaps if s.committed_at < cut_snap and s.snapshot_id not in keep]
            # an unpartitioned table's files metadata has no `partition` column: it is one group
            pc = (
                "partition"
                if "partition" in [f.name for f in spark.table(f"{full}.files").schema.fields]
                else "spec_id"
            )
            small = q(f"""SELECT count(*) parts, coalesce(sum(n), 0) files FROM (SELECT {pc}, count(*) n FROM {full}.files
                          WHERE file_size_in_bytes < {int(TARGET_FILE_BYTES * MIN_FILE_SIZE_RATIO)} GROUP BY {pc} HAVING count(*) >= {MIN_INPUT_FILES})""")[
                0
            ]
            # files under an older partition spec: default-spec-id from the table's current metadata file (hadoop catalog)
            mdir = os.path.join(config.WAREHOUSE, args.namespace, t, "metadata")
            with open(os.path.join(mdir, "version-hint.text")) as fh:
                ver = fh.read().strip()
            with open(os.path.join(mdir, f"v{ver}.metadata.json")) as fh:
                spec_now = json.load(fh)["default-spec-id"]
            old_layout = q(f"SELECT count(*) FROM {full}.files WHERE spec_id <> {spec_now}")[0][0]
            compact = old_layout == 0 or args.migrate_layout
            orphans = q(
                f"CALL {config.CATALOG}.system.remove_orphan_files(table => '{ident}', "
                f"older_than => TIMESTAMP '{cut_orphan:%Y-%m-%d %H:%M:%S}', dry_run => true)"
            )
            say(
                f"{t}: {f0.n} data files, {f0.b / 1e6:,.1f} MB, {len(snaps)} snapshots, {len(tags0)} tags; would compact "
                f"{small.files} files in {small.parts} partitions"
                + (
                    f" (SKIPPED: {old_layout} files in an older partition spec would be rewritten; --migrate-layout to allow)"
                    if not compact
                    else f" + {old_layout} older-spec files (--migrate-layout)"
                    if old_layout
                    else ""
                )
                + f"; would expire {len(would_expire)} snapshots; orphan files {len(orphans)}"
                + (f" e.g. {orphans[0][0].rsplit('/', 1)[-1]}" if orphans else "")
            )
            if not args.apply:
                continue
            if compact:
                rw = q(f"""CALL {config.CATALOG}.system.rewrite_data_files(table => '{ident}', strategy => 'binpack',
                           options => map('min-input-files', '{MIN_INPUT_FILES}', 'target-file-size-bytes', '{TARGET_FILE_BYTES}'))""")[
                    0
                ]
                rw_txt = f"compacted {rw.rewritten_data_files_count} -> {rw.added_data_files_count} files"
            else:
                rw_txt = f"compaction skipped ({old_layout} older-spec files kept as they are)"
            rm = q(f"CALL {config.CATALOG}.system.rewrite_manifests(table => '{ident}')")[0]
            ex = q(f"""CALL {config.CATALOG}.system.expire_snapshots(table => '{ident}', older_than => TIMESTAMP '{cut_snap:%Y-%m-%d %H:%M:%S}',
                       retain_last => {RETAIN_LAST})""")[0]
            ro = q(
                f"CALL {config.CATALOG}.system.remove_orphan_files(table => '{ident}', older_than => TIMESTAMP '{cut_orphan:%Y-%m-%d %H:%M:%S}')"
            )
            # checks
            fp1 = tuple(q(fp_sql)[0])
            tags1 = {r.name: r.snapshot_id for r in q(f"SELECT name, snapshot_id FROM {full}.refs WHERE type = 'TAG'")}
            unreadable = []
            for name in tags1:
                try:
                    q(f"SELECT count(*) FROM {full} VERSION AS OF '{name}'")
                except Exception as e:  # a tag whose files were deleted would fail here
                    unreadable.append((name, str(e)[:120]))
            paths = [r[0] for r in q(f"SELECT file_path FROM {full}.files")]
            missing = [p for p in paths if not os.path.exists(p.removeprefix("file:"))]
            f1 = q(f"SELECT count(*) n, coalesce(sum(file_size_in_bytes), 0) b FROM {full}.files")[0]
            cur = q(
                f"SELECT snapshot_id, operation, summary['run_id'] r FROM {full}.snapshots ORDER BY committed_at DESC LIMIT 1"
            )[0]
            ok = fp0 == fp1 and tags0 == tags1 and not unreadable and not missing
            say(
                f"{t}: {rw_txt}; manifests "
                f"{rm.rewritten_manifests_count} -> {rm.added_manifests_count}; expired: {ex.deleted_data_files_count} data files, "
                f"{ex.deleted_manifest_files_count} manifests, {ex.deleted_manifest_lists_count} manifest lists; orphans removed {len(ro)}; "
                f"now {f1.n} data files, {f1.b / 1e6:,.1f} MB; newest snapshot {cur.operation} run_id {cur.r}; "
                f"CHECK {'PASS' if ok else 'FAIL'} (data unchanged {fp0 == fp1}, tags unchanged {tags0 == tags1}, "
                f"tags readable {not unreadable}, current files present {not missing})"
            )
            if not ok:
                bad.append((t, unreadable[:2], missing[:2]))
                # stop here: expiry and orphan removal are permanent, so no further table is touched after a failed check
                left = tables[tables.index(t) + 1 :]
                say(f"{t}: CHECK FAILED: stopping; {len(left)} table(s) not maintained: {left}")
                break
    finally:  # also on an error: never leave the run_id property set or Spark running
        if args.apply:
            spark.conf.unset("spark.sql.iceberg.snapshot-property.run_id")
        spark.stop()
    if bad:
        say(f"STOP (exit {EXIT_CHECK}): checks failed {bad}")
        return EXIT_CHECK
    say("RESULT PASS" if args.apply else "DRY RUN complete: nothing was changed")
    return 0


if __name__ == "__main__":
    sys.exit(main())
