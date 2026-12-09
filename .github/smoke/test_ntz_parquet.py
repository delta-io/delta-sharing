"""Real E2E reproduction of #745, run by the two-user smoke workflow (not by pytest in CI)."""
import os

import delta_sharing

PROFILE = os.environ["DELTA_SHARING_TEST_PROFILE"]
TABLE = "share8.default.timestampntz_cdf_table"


def test_load_timestampntz_table_in_parquet_format():
    pdf = delta_sharing.load_as_pandas(f"{PROFILE}#{TABLE}", use_delta_format=False)
    assert sorted(pdf["id"].tolist()) == [2, 3]
