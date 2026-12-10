"""The Spark/Delta writer must produce exactly the oracle's bitemporal silver."""

import pandas as pd
import pytest

from hl7lake.evaluate import score
from hl7lake.lake.gold import build_view
from hl7lake.lake.memory import MemoryLake
from hl7lake.sim.simulator import SimConfig, simulate
from hl7lake.sim.transport import PROFILES, deliver

pytestmark = pytest.mark.spark


@pytest.fixture(scope="module")
def spark():
    from hl7lake.lake.spark_session import get_spark

    s = get_spark("hl7lake-tests", cores=2, shuffle_partitions=4)
    yield s
    s.stop()


def _batches(deliveries, n):
    size = len(deliveries) // n + 1
    for i in range(n):
        chunk = deliveries[i * size:(i + 1) * size]
        if chunk:
            yield [(d.msg.msg_id, d.msg.raw) for d in chunk], chunk[-1].arrival_ts


def _norm(df: pd.DataFrame, keys: list[str]) -> pd.DataFrame:
    cols = sorted(df.columns)
    out = df[cols].astype(object).where(df[cols].notna(), None)
    return out.sort_values([*keys, "valid_from", "tx_from", "row_hash"]).reset_index(drop=True)


def test_spark_silver_matches_oracle(spark, tmp_path):
    from hl7lake.lake.spark_lake import DeltaLake

    sim = simulate(SimConfig(n_patients=120, days=20, seed=21))
    dl = deliver(sim.messages, PROFILES["severe"], seed=4)
    oracle, lake = MemoryLake(), DeltaLake(spark, tmp_path / "lake")
    for raws, tx in _batches(dl, 5):
        oracle.ingest(raws, tx)
        lake.ingest(raws, tx)
    want, got = oracle.silver(), lake.silver()
    for name, keys in (("demographics", ["src_mrn"]), ("encounters", ["visit_id"]), ("labs", ["order_id", "loinc"])):
        w, g = _norm(getattr(want, name), keys), _norm(getattr(got, name), keys)
        assert len(w) == len(g), name
        pd.testing.assert_frame_equal(w, g, check_dtype=False, obj=name)
    assert score(build_view(got), sim.truth)["facts_misattributed"] == 0


def test_redelivery_is_a_noop(spark, tmp_path):
    from hl7lake.lake.spark_lake import DeltaLake

    sim = simulate(SimConfig(n_patients=20, days=20, seed=2))
    raws = [(m.msg_id, m.raw) for m in sim.messages]
    lake = DeltaLake(spark, tmp_path / "lake")
    first = lake.ingest(raws, tx_ts=100)
    again = lake.ingest(raws, tx_ts=200)
    assert first.new_messages == len(raws) and again.new_messages == 0 and again.redeliveries == len(raws)
    assert lake.table("silver_demographics").filter("tx_from = 200").count() == 0
