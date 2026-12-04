import importlib.util
import json
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / "sized_posting_segments.py"
spec = importlib.util.spec_from_file_location("sized_posting_segments", SCRIPT)
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)


def test_footer_without_the_field_is_the_fixed_layout():
    assert mod.sized_shards(json.dumps({"doc_count": 3}).encode()) is None


def test_sized_footer_reports_its_count():
    assert mod.sized_shards(json.dumps({"doc_count": 3, "posting_blob_shards": 4}).encode()) == 4
