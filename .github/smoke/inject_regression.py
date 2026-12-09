"""Simulate a client regression in a checkout: load_as_pandas drops its last row."""
from pathlib import Path
import sys

path = Path(sys.argv[1]) / "python/delta_sharing/reader.py"
text = path.read_text()
anchor = "        col_map = {}\n        for col in merged.columns:\n"
# The first occurrence is in to_pandas (the snapshot read path); leave table changes alone.
start = text.index("    def to_pandas(self)")
at = text.index(anchor, start)
assert at < text.index("    def table_changes_to_pandas"), "anchor not in to_pandas"
path.write_text(text[:at] + "        merged = merged.iloc[:-1]  # simulated regression\n" + text[at:])
print("injected simulated regression")
