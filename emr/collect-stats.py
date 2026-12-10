"""Write the four-run communication report from completed full-corpus EMR runs."""

import argparse
import gzip
import json
import re
import subprocess
from datetime import datetime
from pathlib import Path
from urllib.parse import urlsplit


CORPUS = "s3://datasets.elasticmapreduce/ngrams/books/20090715/eng-us-all/3gram/data"
CONFIGURATIONS = (
    ("pairs", False), ("pairs", True), ("stripes", False), ("stripes", True),
)
JOB_METRICS = re.compile(
    r"^=== (Job[1-4]-[^\r\n]+) ===\s*"
    r"Records sent to reducers:[ \t]+(\d+)\s*"
    r"Bytes sent to reducers:[ \t]+(\d+)\s*"
    r"Distinct keys:[ \t]+(\d+)$", re.MULTILINE,
)


def aws(region, *command):
    return subprocess.check_output(["aws", *command, "--region", region, "--no-cli-pager"])


def collect(run):
    region = run["Region"]
    cluster = run["ClusterId"]
    steps = json.loads(aws(region, "emr", "list-steps", "--cluster-id", cluster,
                           "--output", "json"))["Steps"]
    step, = [item for item in steps if item["Name"].startswith("Run ")]
    if step["Status"]["State"] != "COMPLETED":
        raise ValueError(f"{cluster}: pipeline step is {step['Status']['State']}")

    output = urlsplit(run["OutputUri"])
    aws(region, "s3api", "head-object", "--bucket", output.netloc,
        "--key", output.path.lstrip("/") + "_SUCCESS")
    uri = f"{run['LogUri']}{cluster}/steps/{step['Id']}/stdout.gz"
    log = gzip.decompress(aws(region, "s3", "cp", uri, "-", "--only-show-errors")).decode("utf-8")
    metrics = JOB_METRICS.findall(log)
    missing = re.search(r"^Trigrams without stats:[ \t]+(\d+)$", log, re.MULTILINE)
    count = re.search(r"^N = (\d+)$", log, re.MULTILINE)
    expected_jobs = ["Job1", "Job2", "Job3", "Job4"]
    if [job[:4] for job, *_ in metrics] != expected_jobs or not (missing and count):
        raise ValueError(f"{cluster}: use a run with the current statistics counters")
    times = step["Status"]["Timeline"]
    elapsed = (datetime.fromisoformat(times["EndDateTime"])
               - datetime.fromisoformat(times["StartDateTime"])).total_seconds()
    return metrics, int(count[1]), int(missing[1]), elapsed


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifests", type=Path, nargs=4,
                        help="One current run manifest per configuration, in any order")
    parser.add_argument("--output", type=Path, default=Path("target/submission/statistics.md"))
    args = parser.parse_args()
    runs = {}
    for path in args.manifests:
        run = json.loads(path.read_text(encoding="utf-8-sig"))
        key = run["Implementation"], run["CombinerEnabled"]
        if run["InputUri"] != CORPUS or key in runs:
            parser.error(f"{path}: expected a unique full-corpus configuration")
        runs[key] = run
    if set(runs) != set(CONFIGURATIONS):
        parser.error("provide pairs and stripes, each with the combiner on and off")
    settings = {(run["Region"], run["InstanceType"], run["Instances"], run["Reducers"])
                for run in runs.values()}
    if len(settings) > 1:
        parser.error("run all four configurations with identical cluster settings")
    region, instance_type, instances, reducers = settings.pop()

    tables = [
        "# Full-corpus communication statistics", "",
        f"Input dataset `{CORPUS}`", "",
        f"Cluster settings were {instances} `{instance_type}` instances in `{region}` "
        f"with {reducers if reducers is not None else 'the cluster default number of'} reducers "
        "for Jobs 1–3. Job 4 chooses up to ten reducers from its sort sample.", "",
        "The record count comes from Hadoop’s reducer input counter. Shuffle bytes are the bytes "
        "fetched by reducers. Distinct keys count full keys, including both tags in Job 3.", "",
        "| Implementation | Combiner | Job | Records | Shuffle bytes | Distinct keys |",
        "|---|---|---|---:|---:|---:|",
    ]
    totals = [
        "", "| Implementation | Combiner | Retained occurrences | Missing stats | Pipeline seconds | EMR cluster |",
        "|---|---|---:|---:|---:|---|",
    ]
    comparable_counts = set()
    for impl, enabled in CONFIGURATIONS:
        run = runs[impl, enabled]
        metrics, count, missing, elapsed = collect(run)
        comparable_counts.add((count, missing, int(metrics[-1][1])))
        combiner = "On" if enabled else "Off"
        for job, *counts in metrics:
            formatted = " | ".join(f"{int(value):,}" for value in counts)
            tables.append(f"| {impl.title()} | {combiner} | {job} | {formatted} |")
        totals.append(f"| {impl.title()} | {combiner} | {count:,} | {missing:,} | "
                      f"{elapsed:.2f} | {run['ClusterId']} |")
    if len(comparable_counts) != 1:
        parser.error("retained, dropped, or scored trigram counts disagree between configurations")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text("\n".join(tables + totals) + "\n", encoding="utf-8")
    print(args.output)


if __name__ == "__main__":
    main()
