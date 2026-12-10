"""The pre-commit PII check (scripts/check_pii.py) blocks personal details, not placeholders."""

import importlib.util
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parent.parent / "scripts/check_pii.py"
spec = importlib.util.spec_from_file_location("check_pii", SCRIPT)
check_pii = importlib.util.module_from_spec(spec)
spec.loader.exec_module(check_pii)


@pytest.fixture
def private_lists(tmp_path, monkeypatch):
    terms = tmp_path / "terms.txt"
    terms.write_text("# comment\njanedoe\n")
    rules = tmp_path / "rules.csv"
    rules.write_text(
        "priority,match_field,pattern,category,canonical_merchant\n"
        "20,merchant_name,corner bistro,restaurants,Corner Bistro\n"
        "20,merchant_name,doordash,food_delivery,DoorDash\n"
        "20,merchant_name,orchard,groceries,Orchard\n"
        "20,merchant_name,abc,groceries,ABC\n"
    )
    allow = tmp_path / "allow.txt"
    allow.write_text("orchard\n")
    monkeypatch.setenv("AMEX_PII_TERMS", str(terms))
    monkeypatch.setenv("AMEX_LABELS_RULES", str(rules))
    monkeypatch.setenv("AMEX_PII_ALLOW", str(allow))
    return check_pii._load_terms(lambda msg: None)


def _check(tmp_path, text, terms, name="file.md"):
    path = tmp_path / name
    path.write_text(text)
    return [p.split(": ", 1)[1] for p in check_pii.find_problems(path, terms)]


@pytest.mark.parametrize(
    ("text", "kind"),
    [
        ("mail jane.doe@mailhost.net", "email address"),
        ("ssh to 192.168.1.20", "IP address"),
        ("ssh me@mypi.local", ".local hostname"),
        ("see /Users/jane/projects", "home directory path"),
        ("see /home/jane/data", "home directory path"),
        ("card 4111 1111 1111 1111", "card-like number"),
        ("call (555) 123-4567", "phone-like number"),
        ("Author: JaneDoe", "private term"),
        ("Guess: Corner Bistro as restaurants", "real merchant name"),
    ],
)
def test_flags_personal_details(tmp_path, private_lists, text, kind):
    assert kind in _check(tmp_path, text, private_lists)


@pytest.mark.parametrize(
    "text",
    [
        "scp file <user>@<pi>.local:",
        "sudo install -m 600 secrets /home/<user>/",
        "bind to 127.0.0.1 only",
        "Co-Authored-By: Claude <noreply@anthropic.com>",
        "boconno <40578009+boconno@users.noreply.github.com>",
        "ignore .claude/settings.local.json",
        'TOKEN = "access-sandbox-11111111-2222-3333-4444-555555555555"',
        "DoorDash is in the synthetic data",  # a public brand the generator uses
        "an orchard of apples",  # a real merchant that is also an everyday word
        "abc",  # too short to be a useful term
        "version 1.2.3.400",
    ],
)
def test_allows_placeholders_and_generic_text(tmp_path, private_lists, text):
    assert _check(tmp_path, text, private_lists) == []


def test_commit_message_comments_are_skipped(tmp_path, private_lists):
    message = "Fix a bug\n# On branch main, by janedoe\n"
    assert _check(tmp_path, message, private_lists, name="COMMIT_EDITMSG") == []


def test_findings_never_show_the_matched_text(tmp_path, private_lists):
    path = tmp_path / "notes.md"
    path.write_text("janedoe at Corner Bistro\n")
    for problem in check_pii.find_problems(path, private_lists):
        assert "janedoe" not in problem.lower()
        assert "bistro" not in problem.lower()


def test_missing_private_lists_warn_and_still_check_patterns(tmp_path, monkeypatch):
    monkeypatch.setenv("AMEX_PII_TERMS", str(tmp_path / "missing.txt"))
    monkeypatch.setenv("AMEX_LABELS_RULES", str(tmp_path / "missing.csv"))
    warnings = []
    terms = check_pii._load_terms(warnings.append)
    assert terms == [] and len(warnings) == 2
    assert _check(tmp_path, "ssh to 10.0.0.5", terms) == ["IP address"]


def test_the_repo_itself_is_clean():
    """Without the private lists (as on any other machine), the patterns alone pass."""
    import subprocess

    files = subprocess.run(
        ["git", "ls-files"], cwd=SCRIPT.parent.parent, capture_output=True, text=True, check=True
    ).stdout.split()
    root = SCRIPT.parent.parent
    skipped = {"uv.lock", "tests/test_check_pii.py"}  # same exclusions as the hook
    problems = [
        p for name in files if name not in skipped for p in check_pii.find_problems(root / name, [])
    ]
    assert problems == []
