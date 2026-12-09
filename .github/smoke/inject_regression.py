"""Simulate a client regression in a checkout: load_as_pandas drops its last row."""
from pathlib import Path
import sys

path = Path(sys.argv[1]) / "python/delta_sharing/reader.py"
text = path.read_text()
anchor = "        col_map = {}\n        for col in merged.columns:\n"
assert text.count(anchor) == 1, "reader anchor not found"
path.write_text(text.replace(anchor, "        merged = merged.iloc[:-1]  # simulated regression\n" + anchor))
print("injected simulated regression")
