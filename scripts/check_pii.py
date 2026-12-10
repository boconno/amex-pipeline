"""Block personal details from commits: a pre-commit hook for files and commit messages.

Two kinds of checks, run on every committed file and on the commit message:

- Patterns: email addresses, IPv4 addresses, `.local` hostnames, home-directory paths,
  card-like and phone-like numbers. Placeholders such as `<user>@<pi>.local`,
  `/home/<user>` and 127.0.0.1 pass.
- Private terms, read from files outside the repo so the lists are never committed:
  - `~/.config/amex-pipeline/pii-terms.txt` (or `$AMEX_PII_TERMS`): names, user names,
    hostnames, email addresses, one per line, `#` for comments.
  - the real merchant patterns in `~/projects/amex-labels/category_rules.csv` (or
    `$AMEX_LABELS_RULES`). Names the synthetic generator or the generic keyword hints
    already use are allowed (public brands in fake or generic data), and so are the
    patterns listed in `~/.config/amex-pipeline/pii-allow.txt` (or `$AMEX_PII_ALLOW`):
    real merchant patterns that are also everyday words. Keep that file outside the repo
    too, since it names real merchants.

Findings print the file, line and kind of match, never the matched text. A missing private
list prints a warning and skips that check, so the hook still runs on another machine.

Usage: python3 scripts/check_pii.py FILE...   (exit 1 when something is found)
"""

import csv
import os
import re
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
GENERIC_SOURCES = (
    REPO / "src/amex_pipeline/synthetic/generate.py",
    REPO / "transform/seeds/category_keyword_hints.csv",
)
DEFAULT_TERMS = Path.home() / ".config/amex-pipeline/pii-terms.txt"
DEFAULT_RULES = Path.home() / "projects/amex-labels/category_rules.csv"
DEFAULT_ALLOW = Path.home() / ".config/amex-pipeline/pii-allow.txt"

# Merchant patterns that are fine to mention: the subject of a sibling project.
ALLOWED_MERCHANTS = {"whoop"}
MIN_TERM_LENGTH = 4

ALLOWED_EMAIL_DOMAINS = ("users.noreply.github.com", "anthropic.com", "example.com")
ALLOWED_IPS = {"127.0.0.1", "0.0.0.0"}
DOC_IP_PREFIXES = ("192.0.2.", "198.51.100.", "203.0.113.")  # RFC 5737 examples

PATTERNS = {
    "email address": re.compile(r"[A-Za-z0-9._%+-]+@([A-Za-z0-9-]+(?:\.[A-Za-z0-9-]+)+)"),
    "IP address": re.compile(r"(?<![\d.])(?:\d{1,3}\.){3}\d{1,3}(?![\d.])"),
    ".local hostname": re.compile(r"(?<![A-Za-z0-9<>-])[A-Za-z0-9-]+\.local\b(?!\.[A-Za-z])"),
    "home directory path": re.compile(r"/(?:Users|home)/(?!<)[A-Za-z0-9._-]+"),
    "card-like number": re.compile(r"(?<![\w-])\d{4}[ -]?\d{4}[ -]?\d{4}[ -]?\d{1,7}(?![\w-])"),
    "phone-like number": re.compile(r"(?<!\d)\(?\d{3}\)?[-. ]\d{3}[-. ]\d{4}(?!\d)"),
}


def _allowed(kind: str, match: re.Match) -> bool:
    text = match.group(0)
    if kind == "email address":
        domain = match.group(1).lower()
        return any(domain == d or domain.endswith("." + d) for d in ALLOWED_EMAIL_DOMAINS)
    if kind == "IP address":
        if text in ALLOWED_IPS or text.startswith(DOC_IP_PREFIXES):
            return True
        return any(int(part) > 255 for part in text.split("."))
    return False


def _term_regex(term: str) -> re.Pattern:
    return re.compile(rf"(?<![a-z0-9]){re.escape(term.lower())}(?![a-z0-9])")


def _read_list(path: Path) -> list[str]:
    lines = (line.split("#", 1)[0].strip() for line in path.read_text().splitlines())
    return [line for line in lines if line]


def _load_terms(warn) -> list[tuple[str, re.Pattern]]:
    terms: list[tuple[str, re.Pattern]] = []

    terms_file = Path(os.environ.get("AMEX_PII_TERMS", DEFAULT_TERMS))
    if terms_file.is_file():
        terms += [("private term", _term_regex(term)) for term in _read_list(terms_file)]
    else:
        warn(f"warning: no private terms file at {terms_file}; names not checked")

    rules_file = Path(os.environ.get("AMEX_LABELS_RULES", DEFAULT_RULES))
    if rules_file.is_file():
        generic = " ".join(p.read_text().lower() for p in GENERIC_SOURCES if p.is_file())
        allow_file = Path(os.environ.get("AMEX_PII_ALLOW", DEFAULT_ALLOW))
        allowed = ALLOWED_MERCHANTS | (
            {a.lower() for a in _read_list(allow_file)} if allow_file.is_file() else set()
        )
        with rules_file.open(newline="") as f:
            for row in csv.DictReader(f):
                pattern = (row.get("pattern") or "").strip().lower()
                if len(pattern) < MIN_TERM_LENGTH or pattern in allowed or pattern in generic:
                    continue
                terms.append(("real merchant name", _term_regex(pattern)))
    else:
        warn(f"warning: no merchant rules at {rules_file}; merchant names not checked")

    return terms


def find_problems(path: Path, terms) -> list[str]:
    try:
        data = path.read_bytes()
    except OSError:
        return []
    if b"\0" in data:
        return []  # binary
    is_commit_message = path.name in {"COMMIT_EDITMSG", "MERGE_MSG", "SQUASH_MSG"}
    problems = []
    for number, line in enumerate(data.decode("utf-8", "replace").splitlines(), 1):
        if is_commit_message and line.startswith("#"):
            continue
        for kind, regex in PATTERNS.items():
            if any(not _allowed(kind, m) for m in regex.finditer(line)):
                problems.append(f"{path}:{number}: {kind}")
        lowered = line.lower()
        for kind, regex in terms:
            if regex.search(lowered):
                problems.append(f"{path}:{number}: {kind}")
                break
    return problems


def main(argv: list[str]) -> int:
    terms = _load_terms(lambda msg: print(msg, file=sys.stderr))
    problems = [p for name in argv for p in find_problems(Path(name), terms)]
    for problem in problems:
        print(problem)
    if problems:
        print(
            "Personal details found (the matched text isn't shown). Remove them, or use a "
            "placeholder such as <user>@<pi>.local.",
            file=sys.stderr,
        )
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
