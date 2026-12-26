"""cdc_engine: the SQL Server CDC strategy's pure builders and decisions."""
import pytest

import cdc_engine
import ct_engine
import load_strategies as ls
import planner
import state_store as ss

LO, HI = "0x0000002A000001F00003", "0x0000002B00000010001A"


def cfg(**kw):
    base = {"id": 1, "src_type": "sqlserver", "src_database": "db", "src_schema": "s", "src_table": "t",
            "sink_catalog": "c", "sink_schema": "b", "sink_table": "t", "primary_key": "id",
            "select_list": "id, v, n", "load_type": "cdc", "cdc_capture_instance": "s_t", "write_mode": "merge"}
    base.update(kw)
    return base


def test_lsn_positions_are_checked_and_upper_cased():
    assert cdc_engine.check_lsn("0x0000002a000001f00003") == LO
    for bad in ("0x12", "12345678901234567890", "0x0000002A000001F0000G", "0x0000002A000001F00003; DROP"):
        with pytest.raises(ValueError):
            cdc_engine.check_lsn(bad)
    assert cdc_engine.decode_position("junk") is None and cdc_engine.decode_position(None) is None


def test_capture_instance_is_a_name():
    with pytest.raises(ValueError):
        cdc_engine.changes_query(cfg(cdc_capture_instance="x]; DROP TABLE y--"), LO, HI, False)


def test_merge_read_keeps_each_keys_last_change_with_op():
    q = cdc_engine.changes_query(cfg(), LO, HI, append=False)
    assert "cdc.fn_cdc_get_all_changes_s_t(sys.fn_cdc_increment_lsn(CONVERT(BINARY(10), '%s', 1))" % LO in q
    assert "N'all')" in q and "all update old" not in q
    assert "ROW_NUMBER() OVER (PARTITION BY [id] ORDER BY __$start_lsn DESC, __$seqval DESC, __$operation DESC)" in q
    assert "WHEN 1 THEN 'D'" in q and "WHEN 2 THEN 'I'" in q and "WHEN 4 THEN 'U'" in q and "AS op" in q


def test_append_read_gives_operation_and_version_and_keyless_before_rows():
    keyed = cdc_engine.changes_query(cfg(write_mode="append"), LO, HI, append=True)
    assert f"AS [{ct_engine.OP_COLUMN}]" in keyed and f"AS [{ct_engine.VERSION_COLUMN}]" in keyed
    assert "N'all')" in keyed and "ROW_NUMBER" not in keyed
    keyless = cdc_engine.changes_query(cfg(write_mode="append", primary_key=""), LO, HI, append=True)
    assert "N'all update old')" in keyless and "WHEN 3 THEN 'B'" in keyless


def test_keyless_merge_is_refused():
    with pytest.raises(ValueError, match="primary_key"):
        cdc_engine.changes_query(cfg(primary_key=""), LO, HI, append=False)
    assert "needs a primary_key" in planner.config_error(cfg(primary_key=""), frozenset(), False)
    assert planner.config_error(cfg(primary_key="", write_mode="append"), frozenset(), False) is None
    assert "cdc_capture_instance" in planner.config_error(cfg(cdc_capture_instance=None), frozenset(), False)


def test_lsn_number_orders_like_the_lsn():
    a, b = cdc_engine.lsn_number_sql(LO), cdc_engine.lsn_number_sql(HI)
    assert int(a) < int(b) and int(a) % 4 == 0
    assert int(cdc_engine.lsn_number_sql("0x00000001000000000001")) == (281474976710656 + 1) * 4


def test_plan_increment():
    assert cdc_engine.plan_increment(LO, LO, None) == "unchanged"
    assert cdc_engine.plan_increment(HI, LO, None) == "unchanged"
    assert cdc_engine.plan_increment(LO, HI, LO) == "read"
    assert cdc_engine.plan_increment(LO, HI, HI) == "reseed"


def test_cdc_is_supported_on_sql_server_only():
    assert ls.supported("sqlserver", "cdc")
    assert "not implemented yet" in ls.unsupported_reason("postgresql", "cdc")
    assert ls.support_matrix()["sqlserver"]["cdc"] == "yes"


def test_append_version_type_follows_the_strategy():
    assert ct_engine.version_type(cfg()) == "decimal(38,0)"
    assert ct_engine.version_type(cfg(load_type="ct")) == "bigint"


def test_routes():
    route = planner._route_cdc
    assert route(cfg(), None)["route"] == "cdc_seed"
    cp = {"phase": ss.INCREMENTAL, "strategy": "cdc", "position": LO, "select_list": "id, v, n"}
    assert route(cfg(), dict(cp, strategy="ct"))["route"] == "cdc_seed"
    assert route(cfg(), dict(cp, position="7"))["route"] == "cdc_seed"
    got = route(cfg(), cp)
    assert got["route"] == "cdc" and got["position"] == LO
    assert planner.position_from(got) == LO
    pending = dict(cp, pending_run_id=9, pending_position=HI)
    assert route(cfg(write_mode="append"), pending)["route"] == "cdc_pending"
    assert planner.retry_plan({"cfg": cfg(write_mode="append"), "route": "cdc"}, pending, 9)["route"] == "cdc_pending"
    assert "cdc_seed" in planner.SEED_ROUTES
