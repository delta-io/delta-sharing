"""Apply a candidate #745 fix to a checkout's converter.py (smoke workflow only)."""
from pathlib import Path
import sys

path = Path(sys.argv[1]) / "python/delta_sharing/converter.py"
text = path.read_text()
arrow_old = '    elif schema_type == "timestamp":\n        # Delta `timestamp` is microsecond precision'
assert text.count(arrow_old) == 1, "to_arrow_type branch not found"
text = text.replace(arrow_old, '    elif schema_type == "timestamp_ntz":\n        return pa.timestamp("us")\n' + arrow_old)
before = text.count('    elif schema_type == "timestamp":\n')
text = text.replace('    elif schema_type == "timestamp":\n', '    elif schema_type in ("timestamp", "timestamp_ntz"):\n')
assert before == 3, f"expected 3 timestamp branches, found {before}"
path.write_text(text)
print("applied #745 candidate fix")
