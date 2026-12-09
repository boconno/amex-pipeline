import json

from amex_pipeline import config
from amex_pipeline.synthetic.generate import build, generate


def test_committed_sample_matches_the_generator(tmp_path):
    """sample_data/ can only be the generator's synthetic output."""
    generate(tmp_path)
    committed = sorted(p.name for p in config.SYNC_DIRS["sample"].glob("*.json"))
    assert committed == sorted(p.name for p in tmp_path.glob("*.json"))
    for name in committed:
        assert (config.SYNC_DIRS["sample"] / name).read_bytes() == (tmp_path / name).read_bytes()


def test_same_seed_same_output_and_edge_cases_present():
    files = build()
    assert files == build()
    pages = list(files.values())
    added = [t for p in pages for t in p["added"]]
    assert any(t["pending"] for t in added)
    assert any(t["pending_transaction_id"] for t in added)
    assert any(t["amount"] < 0 and t["merchant_name"] for t in added)  # refund
    assert any(p["modified"] for p in pages) and any(p["removed"] for p in pages)
    assert any(p["has_more"] for p in pages)  # multi-page sync
    times = [t["authorized_datetime"] for t in added]
    assert any(times) and not all(times)  # both known and unknown time of day
    json.dumps(pages)  # serializable
