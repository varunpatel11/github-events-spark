"""Command line: download, pipeline, experiments, render.

gh-events download    --start 2025-01-15 --days 1 --out data/raw
gh-events pipeline    --raw data/raw --lake data/lake --report build/pipeline.json
gh-events experiments --lake data/lake --report build/experiments.json
gh-events render      --pipeline build/pipeline.json --experiments build/experiments.json
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from gh_events import download


def _spark_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--master", default="local[*]")
    parser.add_argument("--driver-memory", default=None, help="e.g. 10g; local mode runs in the driver JVM")
    parser.add_argument("--local-dir", default=None, help="Spark scratch space for shuffle and spill files")
    parser.add_argument("--shuffle-partitions", type=int, default=None)


def _spark(args):
    from gh_events.spark_session import build_spark

    return build_spark(
        master=args.master,
        driver_memory=args.driver_memory,
        shuffle_partitions=args.shuffle_partitions,
        local_dir=args.local_dir,
    )


def cmd_pipeline(args) -> None:
    from gh_events.config import LakePaths
    from gh_events.pipeline import run_pipeline

    manifest_path = args.manifest or args.raw / "manifest.json"
    manifest = json.loads(manifest_path.read_text()) if manifest_path.exists() else None
    spark = _spark(args)
    try:
        report = run_pipeline(
            spark,
            args.raw,
            LakePaths(args.lake),
            manifest=manifest,
            max_records_per_file=args.max_records_per_file,
            max_corrupt_pct=args.max_corrupt_pct,
            report_path=args.report,
        )
    finally:
        spark.stop()
    failed = [c for c in report["checks"] if not c["passed"]]
    print(f"pipeline {report['status']}: {len(report['checks']) - len(failed)}/{len(report['checks'])} checks passed")
    for name, step in report["steps"].items():
        print(f"  {name:<16} {step['wall_s']:>9.1f} s")


def cmd_experiments(args) -> None:
    from gh_events.config import LakePaths
    from gh_events.experiments import run_all
    from gh_events.pipeline import host_info
    from gh_events.spark_session import runtime_info

    lake = LakePaths(args.lake)
    spark = _spark(args)
    try:
        report = {"kind": "experiments", "host": host_info(), "spark": runtime_info(spark)}
        report["experiments"] = run_all(
            spark,
            lake.silver,
            lake.scratch,
            partitions=args.partitions,
            top_repos=args.top_repos,
            target_file_mb=args.target_file_mb,
            repeats=args.repeats,
            only=args.only,
        )
    finally:
        spark.stop()
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.report.write_text(json.dumps(report, indent=2, default=str))
    print(f"wrote {args.report}")


def cmd_render(args) -> None:
    from gh_events.report import render

    pipeline = json.loads(args.pipeline.read_text()) if args.pipeline and args.pipeline.exists() else None
    experiments = None
    if args.experiments and args.experiments.exists():
        experiments = json.loads(args.experiments.read_text())["experiments"]
    text = render(pipeline, experiments)
    if args.out:
        args.out.write_text(text)
    print(text)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        prog="gh-events", description=__doc__, formatter_class=argparse.RawTextHelpFormatter
    )
    sub = parser.add_subparsers(dest="command", required=True)

    dl = sub.add_parser("download", help="fetch GH Archive hours and write manifest.json")
    download.add_arguments(dl)
    dl.set_defaults(func=download.run)

    pl = sub.add_parser("pipeline", help="bronze -> silver -> gold with data-quality gates")
    pl.add_argument("--raw", type=Path, required=True)
    pl.add_argument("--lake", type=Path, required=True)
    pl.add_argument("--manifest", type=Path, default=None)
    pl.add_argument("--report", type=Path, default=Path("build/pipeline.json"))
    pl.add_argument("--max-records-per-file", type=int, default=2_000_000)
    pl.add_argument("--max-corrupt-pct", type=float, default=0.1)
    _spark_args(pl)
    pl.set_defaults(func=cmd_pipeline)

    ex = sub.add_parser("experiments", help="before/after tuning experiments on silver")
    ex.add_argument("--lake", type=Path, required=True)
    ex.add_argument("--report", type=Path, default=Path("build/experiments.json"))
    ex.add_argument("--partitions", type=int, default=200)
    ex.add_argument("--top-repos", type=int, default=20_000)
    ex.add_argument("--target-file-mb", type=int, default=128)
    ex.add_argument("--repeats", type=int, default=2)
    ex.add_argument("--only", nargs="*", default=None)
    _spark_args(ex)
    ex.set_defaults(func=cmd_experiments)

    rd = sub.add_parser("render", help="Markdown tables from the JSON reports")
    rd.add_argument("--pipeline", type=Path, default=None)
    rd.add_argument("--experiments", type=Path, default=None)
    rd.add_argument("--out", type=Path, default=None)
    rd.set_defaults(func=cmd_render)

    args = parser.parse_args(argv)
    args.func(args)


if __name__ == "__main__":
    main()
