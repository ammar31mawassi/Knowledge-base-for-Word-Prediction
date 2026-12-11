"""Run the Homework 2 edge cases or compare all modes on a real SequenceFile."""

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from math import isclose
import os
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
from time import perf_counter


ROOT = Path(__file__).resolve().parents[1]
EXPECTED_COUNTS = {
    "black tea leaves\t5\t0",
    "green tea leaves\t3\t0",
    "red apple jam\t4\t3",
    "red apple juice\t2\t1",
    "red apple pie\t1\t1",
    "red apple tart\t0\t2",
}
# Each row contains r, N0, N1, T01, and T10.
EXPECTED_BUCKETS = {
    "1\t1\t2\t1\t3",
    "2\t1\t1\t1\t0",
    "3\t1\t1\t0\t4",
    "4\t1\t0\t3\t0",
    "5\t1\t0\t0\t0",
}
EXPECTED_SCORES = {
    "black tea leaves": 0,
    "green tea leaves": 4 / 44,
    "red apple juice": 4 / 44,
    "red apple pie": 1 / 44,
    "red apple tart": 1 / 44,
}

CONTAINER_RUN = r"""
set -eu
cd "$(mktemp -d)"
cp /input-data input
start=$SECONDS
java -cp "$HW2_TEST_CLASSPATH" dsp.ass2.Driver input output "$1" "$3" "$2" \
    > /results/driver.log 2>&1
printf 'Pipeline: %ss\n' "$((SECONDS - start))" >> /results/driver.log
if [ "$3" = text ]; then
    start=$SECONDS
    java -cp "$HW2_TEST_CLASSPATH" org.apache.hadoop.fs.FsShell \
        -text 'output/job1/part-r-*' 'output/job2/part-r-*' \
        > /results/intermediate.tsv 2>> /results/driver.log
    printf 'Decode intermediates: %ss\n' "$((SECONDS - start))" >> /results/driver.log
fi
start=$SECONDS
cp -R output /results/
printf 'Copy results: %ss\n' "$((SECONDS - start))" >> /results/driver.log
"""


def require(condition, message):
    if not condition:
        raise SystemExit(message)


def prepare_fixture(run_root):
    rows = (ROOT / "test" / "edge-cases.tsv").read_bytes().splitlines()
    # TextInputFormat uses the byte offset as the input key. Even-length ASCII
    # rows plus LF make offsets alternate between even and odd on every host.
    require(len(rows) == 12 and all(row.isascii() and len(row) % 2 == 0 for row in rows),
            "Fixture rows must be ASCII with even byte lengths.")
    (run_root / "edge-cases.tsv").write_bytes(b"\n".join(rows) + b"\n")
    (run_root / "single-key.tsv").write_bytes(rows[0] + b"\n")


def build_classpath(run_root, maven_repo):
    mvn = shutil.which("mvn")
    require(mvn is not None, "Maven must be available on PATH.")
    cp_file = run_root / "classpath.txt"
    subprocess.run(
        [mvn, "-B", "compile", "dependency:build-classpath",
         f"-Dmaven.repo.local={maven_repo}", f"-Dmdep.outputFile={cp_file}"],
        cwd=ROOT, check=True,
    )
    jars = [
        "/m2/" + Path(jar).relative_to(maven_repo).as_posix()
        for jar in cp_file.read_text(encoding="utf-8").strip().split(os.pathsep)
    ]
    return ":".join(["/project/local-conf", "/project/target/classes", *jars])


def run_case(run_root, maven_repo, classpath, fixture, impl, combiner, input_mode):
    label = f"{fixture.stem}-{impl}-{combiner}"
    run_dir = run_root / label
    run_dir.mkdir()
    print(f"Running {label}", flush=True)
    # Hadoop resolves its own hostname when submitting each job.
    started = perf_counter()
    result = subprocess.run(
        ["docker", "run", "--rm", "-i", "--network", "none",
         "--hostname", "hw2-local", "--add-host", "hw2-local:127.0.0.1",
         "--mount", f"type=bind,source={ROOT},target=/project,readonly",
         "--mount", f"type=bind,source={maven_repo},target=/m2,readonly",
         "--mount", f"type=bind,source={fixture},target=/input-data,readonly",
         "--mount", f"type=bind,source={run_dir},target=/results",
         "--workdir", "/results", "--env", f"HW2_TEST_CLASSPATH={classpath}",
         "eclipse-temurin:8-jre", "bash", "-s", "--", combiner, impl, input_mode],
        input=CONTAINER_RUN.encode("ascii"),
    )
    print(f"{label} wall time: {perf_counter() - started:.1f}s", flush=True)
    log_path = run_dir / "driver.log"
    if result.returncode != 0 and log_path.exists():
        print("\n".join(log_path.read_text(encoding="utf-8").splitlines()[-30:]))
    require(result.returncode == 0, f"{label} failed. See {run_dir}.")
    return run_dir


def read_scores(run_dir):
    final_dir = run_dir / "output" / "job4"
    parts = sorted(final_dir.glob("part-r-*"))
    require(parts and (final_dir / "_SUCCESS").exists(),
            f"{run_dir.name}: missing successful final output.")
    rows = [
        line.split("\t") for part in parts
        for line in part.read_text(encoding="utf-8").splitlines()
    ]
    scores = {trigram: float(score) for trigram, score in rows}
    require(len(rows) == len(scores), f"{run_dir.name}: duplicate trigrams.")
    # Hadoop compares Java strings by UTF-16 code units.
    sort_keys = [(tuple(word.encode("utf-16-be") for word in trigram.split(" ", 2)[:2]), -float(score))
                 for trigram, score in rows]
    require(sort_keys == sorted(sort_keys), f"{run_dir.name}: output is out of order.")
    return scores


def check_scores(run_dir, expected):
    scores = read_scores(run_dir)
    require(scores.keys() == expected.keys(), f"{run_dir.name}: wrong trigrams. Got {scores}.")
    for trigram, score in scores.items():
        require(isclose(score, expected[trigram], rel_tol=1e-12, abs_tol=0),
                f"{run_dir.name}: {trigram} scored {score}, expected {expected[trigram]}.")


def check_main_case(run_dir):
    rows = (run_dir / "intermediate.tsv").read_text(encoding="utf-8").splitlines()
    expected = EXPECTED_COUNTS | EXPECTED_BUCKETS
    require(len(rows) == len(expected) and set(rows) == expected,
            f"{run_dir.name}: wrong count or bucket rows. Got {rows}.")
    log = (run_dir / "driver.log").read_text(encoding="utf-8")
    require(re.search(r"^N = 22$", log, re.MULTILINE), f"{run_dir.name}: expected N = 22.")
    for label in ("Records sent to reducers", "Bytes sent to reducers", "Distinct keys"):
        require(len(re.findall(rf"^{label}:\s+\d+$", log, re.MULTILINE)) == 4,
                f"{run_dir.name}: expected a {label} counter for all four jobs.")
    join_log = log.split("=== Job3-ProbabilityJoin ===", 1)[1].split("=== Job4-FinalSort ===", 1)[0]
    require(re.search(r"^Distinct keys:[ \t]+9$", join_log, re.MULTILINE),
            f"{run_dir.name}: expected 9 distinct tagged keys in Job 3.")
    require(re.search(r"^Trigrams without stats:[ \t]+1$", join_log, re.MULTILINE),
            f"{run_dir.name}: expected one trigram without statistics.")
    check_scores(run_dir, EXPECTED_SCORES)


def run_and_check(run_root, maven_repo, classpath, fixture, implementation, combiner, input_mode):
    run_dir = run_case(run_root, maven_repo, classpath, fixture, implementation, combiner, input_mode)
    if input_mode == "seq":
        scores = read_scores(run_dir)
        require(scores, f"{run_dir.name}: the sample yielded no scored trigrams.")
        log = (run_dir / "driver.log").read_text(encoding="utf-8")
        n = re.search(r"^N = ([1-9]\d*)$", log, re.MULTILINE)
        require(n is not None, f"{run_dir.name}: missing retained occurrence total.")
        print(f"PASS {run_dir.name}: N = {n[1]}, {len(scores):,} scored trigrams", flush=True)
        return int(n[1]), scores
    if fixture.name == "single-key.tsv":
        check_scores(run_dir, {"red apple juice": 0})
    else:
        check_main_case(run_dir)
    print(f"PASS {run_dir.name}", flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs", type=int, default=1, choices=range(1, 6),
                        help="Number of local cases to run concurrently (default: %(default)s)")
    parser.add_argument("--sample", type=Path, help="Run all four modes on a local SequenceFile")
    args = parser.parse_args()
    sample = args.sample.resolve() if args.sample else None
    if sample and not sample.is_file():
        parser.error(f"sample file not found: {sample}")
    started = perf_counter()
    require(shutil.which("docker") is not None, "Docker must be available on PATH.")
    target = ROOT / "target"
    target.mkdir(exist_ok=True)
    run_root = Path(tempfile.mkdtemp(prefix="edge-cases-", dir=target))
    print(f"Logs and outputs: {run_root}", flush=True)
    if sample is None:
        prepare_fixture(run_root)
    maven_repo = Path.home() / ".m2" / "repository"
    build_started = perf_counter()
    classpath = build_classpath(run_root, maven_repo)
    print(f"Maven and classpath: {perf_counter() - build_started:.1f}s", flush=True)
    fixture = sample or run_root / "edge-cases.tsv"
    input_mode = "seq" if sample else "text"
    cases = [
        (fixture, impl, combiner, input_mode)
        for impl in ("pairs", "stripes")
        for combiner in ("false", "true")
    ]
    if sample is None:
        cases.append((run_root / "single-key.tsv", "pairs", "true", "text"))
    baseline = None
    # Each case has its own container and output directory.
    with ThreadPoolExecutor(max_workers=args.jobs) as executor:
        pending = [executor.submit(run_and_check, run_root, maven_repo, classpath, *case)
                   for case in cases]
        for result in as_completed(pending):
            checked = result.result()
            if baseline is None:
                baseline = checked
            else:
                require(checked == baseline, "Sample results differ across configurations.")
    if sample:
        print("All four configurations produced identical scored rows.")
    print(f"Total suite time: {perf_counter() - started:.1f}s")


if __name__ == "__main__":
    main()
