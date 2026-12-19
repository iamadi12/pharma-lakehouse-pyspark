import os
import sys

import pytest

os.environ["LAKE_FORMAT"] = "parquet"   # tests run anywhere, no Delta/Maven needed
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


@pytest.fixture(scope="session")
def spark():
    from pipeline import get_spark
    session, _ = get_spark("tests")
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
