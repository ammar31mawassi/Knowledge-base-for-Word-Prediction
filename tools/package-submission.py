"""Package the tracked sources, completed reports, and S3 output link."""

import argparse
from io import BytesIO
from pathlib import Path
import subprocess
from urllib.parse import urlsplit
from zipfile import ZIP_DEFLATED, ZipFile


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--ammar-username", required=True)
    parser.add_argument("--ammar-id", required=True)
    parser.add_argument("--mohammad-username", required=True)
    parser.add_argument("--mohammad-id", required=True)
    parser.add_argument("--output-uri", required=True, help="Grader-accessible final S3 directory")
    parser.add_argument("--statistics", type=Path, default=Path("target/submission/statistics.md"))
    parser.add_argument("--analysis", type=Path, default=Path("target/submission/analysis.md"))
    parser.add_argument("--zip", type=Path, default=Path("target/assignment2.zip"))
    args = parser.parse_args()
    uri = urlsplit(args.output_uri)
    if uri.scheme != "s3" or not uri.netloc or not uri.path.endswith("/job4/"):
        parser.error("--output-uri must be the final s3://.../job4/ directory")

    stats = args.statistics.read_text(encoding="utf-8-sig")
    analysis = args.analysis.read_text(encoding="utf-8-sig")
    if not stats.startswith("# Full-corpus communication statistics") or not analysis.strip():
        parser.error("provide a completed full-corpus statistics report and an analysis report")
    if "Write your judgment here." in analysis:
        parser.error("fill in the ten judgments in the analysis before packaging")

    readme = (
        "# Homework 2 submission\n\n"
        f"- Ammar Mawassi | {args.ammar_username} | {args.ammar_id}\n"
        f"- Mohammad Egbaria | {args.mohammad_username} | {args.mohammad_id}\n\n"
        f"Final output directory\n\n{args.output_uri}\n\n"
        "Reports are in reports/statistics.md and reports/analysis.md.\n\n"
    )
    source = subprocess.check_output(["git", "archive", "--format=zip", "HEAD"])
    args.zip.parent.mkdir(parents=True, exist_ok=True)
    with ZipFile(BytesIO(source)) as tracked, ZipFile(args.zip, "w", ZIP_DEFLATED) as submission:
        for name in tracked.namelist():
            if not name.endswith("/"):
                submission.writestr(name, tracked.read(name))
        submission.writestr("README", readme + tracked.read("README.md").decode("utf-8"))
        submission.writestr("reports/statistics.md", stats)
        submission.writestr("reports/analysis.md", analysis)
    print(args.zip)


if __name__ == "__main__":
    main()
