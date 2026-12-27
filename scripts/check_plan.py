"""Check FISSION's task mappings. This never contacts a live cluster."""
import csv
import re
from pathlib import Path

DOCS = Path(__file__).resolve().parents[1] / "docs"
REVIEWS = {"F10", "F29", "F30", "F31", "F32"}


def check(docs):
    prd = (docs / "05-prd.md").read_text(encoding="utf-8")
    requirements = dict(re.findall(r"^\| (R\d+) \| (Required|Stretch) \|", prd, re.M))
    if not requirements:
        raise ValueError("No PRD requirements found")
    backlog = (docs / "06-engineering-backlog.md").read_text(encoding="utf-8")
    lines = [line for line in backlog.splitlines() if re.match(r"^\| \S+ F\d+ \|", line)]
    with (docs / "tasks.csv").open(encoding="utf-8-sig", newline="") as f:
        tasks = list(csv.DictReader(f))
    if len(lines) != len(tasks):
        raise ValueError("Different task counts in Markdown and CSV")
    seen, covered = set(), set()
    for line, row in zip(lines, tasks):
        task, review = row["ID"], row["Review"]
        if not re.fullmatch(r"F\d+", task) or task in seen:
            raise ValueError(f"Invalid or duplicate ID {task}")
        deps = row["Dependencies"].split()
        if not set(deps) <= seen:
            raise ValueError(f"{task} has a missing or out-of-order dependency")
        reqs = set(row["Requirements"].split())
        if not reqs or not reqs <= requirements.keys():
            raise ValueError(f"{task} has missing or unknown PRD coverage")
        if review not in {"V", "D", "Q", "VD", "VQ", "DQ", "VDQ", "Support"}:
            raise ValueError(f"{task} needs a valid Review code")
        if task in REVIEWS and review != "VDQ":
            raise ValueError(f"{task} must address all three criteria")
        if not row["Acceptance"].strip():
            raise ValueError(f"{task} needs acceptance evidence")
        first, *cells = [s.strip() for s in line.strip("|").split("|")]
        status = {"☐": "Open", "◉": "Active", "⊘": "Blocked", "☑": "Done"}
        if status.get(first.split()[0]) != row["Status"]:
            raise ValueError(f"{task} status differs between Markdown and CSV")
        expected = [row["Owner"], row["Hours"], ", ".join(deps) or "—",
                    row["Requirements"], review, row["Task"], row["Acceptance"]]
        if first.split()[-1] != task or cells != expected:
            raise ValueError(f"{task} differs between Markdown and CSV")
        seen.add(task)
        covered.update(reqs)
    if not REVIEWS <= seen:
        raise ValueError(f"Missing technical reviews: {sorted(REVIEWS - seen)}")
    missing = {r for r, priority in requirements.items() if priority == "Required"} - covered
    if missing:
        raise ValueError(f"Required PRD items without tasks: {sorted(missing)}")
    print(f"Checked {len(tasks)} tasks and {len(covered)} mapped requirements.")


if __name__ == "__main__":
    check(DOCS)
