"""Real E2E check run by the two-user smoke workflow (not by pytest in CI)."""
import os

import delta_sharing

PROFILE = os.environ["DELTA_SHARING_TEST_PROFILE"]


def test_load_table1_in_parquet_format():
    pdf = delta_sharing.load_as_pandas(f"{PROFILE}#share1.default.table1", use_delta_format=False)
    assert len(pdf) == 2
    assert sorted(pdf["date"].astype(str)) == ["2021-04-28", "2021-04-28"]
