"""Extract the five highest-scoring continuations for each requested prefix."""

import argparse
from bisect import insort
from html import escape
from pathlib import Path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("parts", type=Path, help="Directory containing the Job 4 part files")
    parser.add_argument("prefixes", nargs=10, help="Ten quoted two-word prefixes")
    parser.add_argument("--output", type=Path, default=Path("target/submission/analysis.md"))
    args = parser.parse_args()
    prefixes = [" ".join(prefix.lower().split()) for prefix in args.prefixes]
    if len(set(prefixes)) != 10 or any(len(prefix.split()) != 2 for prefix in prefixes):
        parser.error("provide ten distinct two-word prefixes")
    parts = sorted(args.parts.glob("part-r-*"))
    if not parts:
        parser.error(f"no part files found in {args.parts}")

    top = {prefix: [] for prefix in prefixes}
    for part in parts:
        with part.open(encoding="utf-8") as rows:
            for row in rows:
                trigram, score = row.rstrip("\n").rsplit("\t", 1)
                prefix, word = trigram.rsplit(" ", 1)
                if prefix in top:
                    scores = top[prefix]
                    insort(scores, (-float(score), word, score))
                    if len(scores) > 5:
                        scores.pop()
    short = [prefix for prefix, scores in top.items() if len(scores) < 5]
    if short:
        parser.error("choose alternatives with five results for " + ", ".join(short))

    output = [
        "# Top-five prediction analysis", "",
        "The entries are ordered by descending deleted-estimation score. Ties are ordered "
        "alphabetically for this report.", "",
        "| Prefix | Top five continuations with scores | Judgment |",
        "|---|---|---|",
    ]
    for prefix, scores in top.items():
        words = ", ".join(f"{escape(word)} ({score})" for _, word, score in scores).replace("|", r"\|")
        output.append(f"| {prefix} | {words} | **Write your judgment here.** |")
    args.output.parent.mkdir(parents=True, exist_ok=True)
    args.output.write_text("\n".join(output) + "\n", encoding="utf-8")
    print(args.output)


if __name__ == "__main__":
    main()
