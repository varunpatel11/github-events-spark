"""Render the benchmark JSON reports as Markdown. Pure Python, so it is unit-tested without Spark."""

from __future__ import annotations

from typing import Any


def _gb(n: float | None) -> str:
    return "n/a" if n is None else f"{n / 1e9:.2f} GB"


def _mb(n: float | None) -> str:
    return "n/a" if n is None else f"{n / 1e6:,.1f} MB"


def _s(n: float | None) -> str:
    return "n/a" if n is None else f"{n:,.1f} s"


def _int(n: Any) -> str:
    return "n/a" if n is None else f"{int(n):,}"


def best_run(variant: dict) -> dict:
    return min(variant["runs"], key=lambda r: r["wall_s"])


def _stage(run: dict) -> dict:
    return run.get("heaviest_shuffle_stage") or {}


def render_environment(pipeline: dict) -> str:
    host, spark = pipeline.get("host", {}), pipeline.get("spark", {})
    run_id = host.get("github_run_id")
    lines = [
        f"- Run: GitHub Actions run `{run_id}`" if run_id else "- Run: local",
        f"- Runner: GitHub-hosted `{host.get('runner_os_image') or host.get('os')}`, "
        f"{host.get('cpus')} vCPU, {host.get('memory_gb')} GB RAM",
        f"- Engine: Spark {spark.get('spark_version')} (`{spark.get('master')}`), Java {spark.get('java_version')}, "
        f"driver memory {spark.get('driver_memory')}, Python {host.get('python')}",
    ]
    return "\n".join(lines)


def render_pipeline(pipeline: dict) -> str:
    ds = pipeline.get("dataset", {})
    counts = pipeline.get("row_counts", {})
    steps = pipeline.get("steps", {})
    out = []
    if ds:
        out += [
            "| Input | Value |",
            "|---|---|",
            f"| GH Archive hours | {ds['hours']} files from {ds['start']} |",
            f"| Compressed (gzip) | {_gb(ds['compressed_bytes'])} |",
            f"| Uncompressed JSON | {_gb(ds['uncompressed_bytes'])} |",
            f"| Events (lines) | {_int(ds['source_records'])} |",
            f"| Download | {_s(ds.get('download_seconds'))} |",
            "",
        ]
    out += ["| Step | Wall time | Rows | Output files | Output size | Shuffle written |", "|---|---|---|---|---|---|"]
    rows_for = {"bronze_write": counts.get("bronze"), "silver_write": counts.get("silver")}
    for name in ("bronze_write", "silver_write", "gold_write"):
        step = steps.get(name)
        if not step:
            continue
        output = step.get("output", {})
        out.append(
            f"| {name} | {_s(step['wall_s'])} | {_int(rows_for.get(name))} | {_int(output.get('files'))} | "
            f"{_mb(output.get('bytes'))} | {_mb(step.get('shuffle_write_bytes'))} |"
        )
    bronze = steps.get("bronze_write")
    cpus = pipeline.get("host", {}).get("cpus")
    if ds and bronze and bronze.get("wall_s") and cpus:
        rate = ds["uncompressed_bytes"] / 1e6 / bronze["wall_s"]
        total = sum(s.get("wall_s", 0) for s in steps.values())
        out += [
            "",
            f"Bronze parsed {rate:,.0f} MB/s of JSON ({rate / cpus:,.0f} MB/s per core). "
            f"All pipeline steps including checks: {_s(total)}.",
        ]
    checks = pipeline.get("checks", [])
    passed = sum(1 for c in checks if c["passed"])
    bc = pipeline.get("bronze_counts", {})
    out += [
        "",
        f"Data quality: {passed}/{len(checks)} checks passed. Bronze {_int(bc.get('rows'))} rows = "
        f"{_int(bc.get('corrupt_rows'))} corrupt + {_int(bc.get('rejected_rows'))} rejected + "
        f"{_int(bc.get('duplicate_rows'))} duplicates + {_int(counts.get('silver'))} silver. "
        f"Bots excluded from gold: {_int((counts.get('silver') or 0) - (counts.get('silver_humans') or 0))} events.",
    ]
    return "\n".join(out)


def render_experiments(exp: dict) -> str:
    out = ["| Experiment | Variant | Best wall time | Key evidence |", "|---|---|---|---|"]

    if sj := exp.get("skew_join"):
        prof = sj["profile"]
        top = prof["top_keys"][0] if prof["top_keys"] else {}
        for name, variant in sj["variants"].items():
            run = best_run(variant)
            stage = _stage(run)
            wall = _s(variant["best_wall_s"])
            skew = run.get("sql", {}).get("aqe_skew", {})
            split = ""
            if skew.get("number of skewed partitions"):
                split = (
                    f"; AQE split {_int(skew['number of skewed partitions'])} skewed partition(s) into "
                    f"{_int(skew.get('number of skewed partition splits'))} reads"
                )
            detect_note = ""
            if name == "salted_no_aqe" and sj.get("hot_key_detection_wall_s") is not None:
                detect_s = float(sj["hot_key_detection_wall_s"])
                total_s = float(variant["best_wall_s"]) + detect_s
                detect_note = f" (+ {_s(detect_s)} hot-key detection = {_s(total_s)} total)"
            out.append(
                f"| Skewed join | {name} | {wall}{detect_note} | join stage: {_int(stage.get('tasks'))} tasks, "
                f"max task {_int(stage.get('task_ms_max'))} ms vs median {_int(stage.get('task_ms_p50'))} ms "
                f"(x{stage.get('skew_ratio_max_over_p50')}){split} |"
            )
        out.append(
            f"| | profile | | top key `{top.get('label')}` = {top.get('share_pct')}% of {_int(prof['rows'])} rows; "
            f"predicted partition skew x{prof['predicted_skew_ratio']}; {sj['hot_keys']} hot keys salted |"
        )

    if bj := exp.get("broadcast_join"):
        for name, variant in bj["variants"].items():
            run = best_run(variant)
            out.append(
                f"| Broadcast vs sort-merge ({_int(bj['dim_rows'])}-row dim) | {name} | {_s(variant['best_wall_s'])} | "
                f"{', '.join(run.get('sql', {}).get('join_operators', [])) or 'n/a'}; "
                f"shuffle written {_mb(run.get('shuffle_write_bytes'))} |"
            )

    if sf := exp.get("small_files"):
        for name in ("naive", "compact"):
            layout, write, read = sf["layouts"][name], sf["writes"][name], sf["reads"][name]
            out.append(
                f"| Small files | {name} | write {_s(write['best_wall_s'])}, read {_s(read['best_wall_s'])} | "
                f"{_int(layout['files'])} files, avg {layout.get('avg_file_mb')} MB, "
                f"{_int(layout.get('files_under_1mb'))} under 1 MB |"
            )

    if pp := exp.get("partition_pruning"):
        for name, variant in pp["variants"].items():
            sql = best_run(variant).get("sql", {})
            wall = _s(variant["best_wall_s"])
            out.append(
                f"| Partition pruning | {name} | {wall} | files read {_int(sql.get('files_read'))}, "
                f"bytes read {_mb(sql.get('bytes_read'))} |"
            )
    return "\n".join(out)


def render(pipeline: dict | None, experiments: dict | None) -> str:
    parts = []
    if pipeline:
        parts += [render_environment(pipeline), "", render_pipeline(pipeline)]
    if experiments:
        parts += ["", render_experiments(experiments)]
    return "\n".join(parts) + "\n"
