"""SQL Server CDC strategy (``load_type`` cdc): a table's changes from its CDC capture instance
(``control.cdc_capture_instance``), MERGEd into the sink by PK, or, in append mode, appended as change rows.

Per cycle, for a seeded table (checkpoint phase ``incremental``):
  1. ``hi`` = ``sys.fn_cdc_get_max_lsn()`` and ``lo`` = the capture instance's ``fn_cdc_get_min_lsn`` (one small
     source query, which also checks that the capture instance belongs to the table);
  2. ``hi`` equal to the checkpoint position -> unchanged (no read); a position below ``lo`` -> the changes after it
     are gone (CDC cleanup passed it): reseed, as CT's retention guard does;
  3. otherwise read ``cdc.fn_cdc_get_all_changes_<ci>(next(position), hi)`` (ONE source read) and MERGE each key's
     last change (I/U/D), or append every change; the checkpoint advances to ``hi`` only after the write commits.
The seed captures ``hi`` BEFORE the full copy, so changes committed during the seed are read again by the first
increment (no gap; the MERGE is idempotent, and an append consumer orders by ``__run_id`` first, see below).

Position (``checkpoint.position``, text): the LSN as ``CONVERT(VARCHAR(22), lsn, 1)`` text (``0x`` + 20 hex digits),
fixed width, so text order is LSN order.

Append mode writes the CT append columns with CDC's values:
  * ``__change_op``: I (insert), U (update, the row after), D (delete, the row before), and, for a table without a
    primary key, B (update, the row before: the capture is read with ``all update old`` so a keyless table's
    consumer can delete the old row and add the new one);
  * ``__change_version``: ``DECIMAL(38,0)`` (an LSN is 80 bits: a BIGINT can't hold it), the change's
    ``__$seqval`` as a number times 4 plus the operation's order (B 0, D 1, I 2, U 3), so one key's changes sort in
    commit order (row locks order one key's changes by their operation LSN) and an update's before row sorts before
    its after row. Snapshot rows (operation S) carry the seed's ``hi`` the same way;
  * a consumer orders one key's rows by (``__run_id``, ``__change_version``): a seed's rows and the changes read
    after it are always written by different runs, and a change can commit after the seed's ``hi`` with an
    operation LSN below it.

Merge mode needs a primary key (the MERGE matches on it); append mode doesn't.

Pure builders are unit-tested in tests/cdc_engine_test.py; source access reuses ``ct_engine``'s JDBC helpers.
"""

from __future__ import annotations

import re
import uuid
from typing import Optional, Tuple

import ct_engine

LSN_TEXT = re.compile(r"^0x[0-9A-Fa-f]{20}$")
VERSION_TYPE = "decimal(38,0)"
# __$operation -> (__change_op, order within one __$seqval)
OPS = {3: ("B", 0), 1: ("D", 1), 2: ("I", 2), 4: ("U", 3)}
CAPTURE_INSTANCE = re.compile(r"^[A-Za-z0-9_]{1,100}$")
GONE_MARKERS = ("insufficient number of arguments were supplied for the procedure or function cdc.fn_cdc_get_all_changes_",
                "Error 313", "error 313")


# ---- position --------------------------------------------------------------------------------------

def check_lsn(text: Optional[str]) -> Optional[str]:
    """An LSN position text, validated (it is spliced into SQL), upper-cased hex; None stays None."""
    if text is None:
        return None
    v = str(text).strip()
    if not LSN_TEXT.match(v):
        raise ValueError(f"invalid CDC position {text!r}: want 0x and 20 hex digits")
    return "0x" + v[2:].upper()


def decode_position(text: Optional[str]) -> Optional[str]:
    """The checkpoint's LSN text, or None when missing or unreadable (the planner then seeds)."""
    try:
        return check_lsn(text) if text else None
    except ValueError:
        return None


# ---- SQL builders (pure) ---------------------------------------------------------------------------

def capture_instance(cfg: dict) -> str:
    ci = str(cfg.get("cdc_capture_instance") or "").strip()
    if not CAPTURE_INSTANCE.match(ci):
        raise ValueError(f"cdc_capture_instance {cfg.get('cdc_capture_instance')!r} is not a capture instance name "
                         "(letters, digits, _)")
    return ci


def has_key(cfg: dict) -> bool:
    return bool(str(cfg.get("primary_key") or "").strip())


def state_sql(cfg: dict) -> str:
    """One row: ``hi`` (the database's max LSN), ``lo`` (the capture instance's min LSN, NULL when it doesn't exist)
    and ``owned`` (1 when the capture instance captures this control row's table)."""
    ci = ct_engine.quote_nstr(capture_instance(cfg))
    obj = ct_engine.quote_nstr(f"{ct_engine.quote_ident(cfg['src_schema'])}.{ct_engine.quote_ident(cfg['src_table'])}")
    return ("SELECT CONVERT(VARCHAR(22), sys.fn_cdc_get_max_lsn(), 1) AS hi, "
            f"CONVERT(VARCHAR(22), sys.fn_cdc_get_min_lsn({ci}), 1) AS lo, "
            f"(SELECT COUNT(*) FROM cdc.change_tables WHERE capture_instance = {ci} "
            f"AND source_object_id = OBJECT_ID({obj})) AS owned")


def _cols(cfg: dict) -> list:
    return [c.strip().strip("[]") for c in str(cfg["select_list"]).split(",") if c.strip()]


def _seqval_number() -> str:
    """``__$seqval`` (BINARY(10): 4 bytes VLF, 4 bytes block, 2 bytes slot) as one DECIMAL(38,0), in LSN order."""
    return ("(CAST(CAST(SUBSTRING(__$seqval, 1, 4) AS BIGINT) AS DECIMAL(38,0)) * 281474976710656 "
            "+ CAST(CAST(SUBSTRING(__$seqval, 5, 4) AS BIGINT) AS DECIMAL(38,0)) * 65536 "
            "+ CAST(SUBSTRING(__$seqval, 9, 2) AS INT))")


def _op_case(column: str = "__$operation") -> str:
    return "CASE " + column + " " + " ".join(f"WHEN {n} THEN '{op}'" for n, (op, _) in sorted(OPS.items())) + " END"


def _order_case(column: str = "__$operation") -> str:
    return "CASE " + column + " " + " ".join(f"WHEN {n} THEN {o}" for n, (_, o) in sorted(OPS.items())) + " END"


def lsn_number_sql(lsn_text: str) -> str:
    """A position's LSN as the DECIMAL(38,0) a snapshot row's ``__change_version`` carries (times 4: order 0)."""
    v = check_lsn(lsn_text)[2:]
    return str((int(v[:8], 16) * 281474976710656 + int(v[8:16], 16) * 65536 + int(v[16:], 16)) * 4)


def changes_query(cfg: dict, lo: str, hi: str, append: bool) -> str:
    """The changes in (``lo``, ``hi``] from the capture instance's all-changes function, as one T-SQL query.

    Merge mode: each key's last change with an ``op`` column (I/U/D), what ``ct_engine.merge_sql`` takes. Append
    mode: every change with ``__change_op`` and ``__change_version`` (see the module docstring); a keyless table is
    read with ``all update old``, so its updates give their row before too (B)."""
    ci = capture_instance(cfg)
    lo, hi = check_lsn(lo), check_lsn(hi)
    keyless = not has_key(cfg)
    if keyless and not append:
        raise ValueError("load_type cdc in merge mode needs a primary_key (use write_mode append for a keyless table)")
    rows = "all update old" if keyless else "all"
    fn = (f"cdc.fn_cdc_get_all_changes_{ci}(sys.fn_cdc_increment_lsn(CONVERT(BINARY(10), '{lo}', 1)), "
          f"CONVERT(BINARY(10), '{hi}', 1), N'{rows}')")
    cols = ", ".join(f"[{c}]" for c in _cols(cfg))
    if append:
        return (f"SELECT {cols}, {_op_case()} AS [{ct_engine.OP_COLUMN}], "
                f"{_seqval_number()} * 4 + {_order_case()} AS [{ct_engine.VERSION_COLUMN}] FROM {fn} c")
    pk = ", ".join(f"[{c.strip()}]" for c in str(cfg["primary_key"]).split(","))
    return (f"SELECT {cols}, op FROM (SELECT {cols}, {_op_case()} AS op, ROW_NUMBER() OVER (PARTITION BY {pk} "
            f"ORDER BY __$start_lsn DESC, __$seqval DESC, __$operation DESC) AS rn FROM {fn} c) x WHERE rn = 1")


def plan_increment(position: str, hi: Optional[str], lo: Optional[str]) -> str:
    """'unchanged' (nothing committed since the position), 'reseed' (CDC cleanup passed the position: the changes
    after it are gone) or 'read'."""
    if hi is None or check_lsn(hi) <= check_lsn(position):
        return "unchanged"
    if lo is not None and check_lsn(lo) > check_lsn(position):
        return "reseed"
    return "read"


def is_gone_error(exc: BaseException) -> bool:
    """A read whose lower bound CDC cleanup passed after planning (SQL Server error 313 from the all-changes
    function): reseed instead of failing."""
    text = str(exc)
    return any(m in text for m in GONE_MARKERS)


# ---- source access ---------------------------------------------------------------------------------

def state(cfg: dict, slots=None) -> Tuple[Optional[str], Optional[str]]:
    """(hi, lo) for the table; raises a clear error when CDC is off or the capture instance isn't the table's."""
    with ct_engine._unit(slots, cfg):
        row = ct_engine._read(ct_engine._spark(), cfg, state_sql(cfg)).first()
    if row is None or row["hi"] is None:
        raise RuntimeError(f"CDC is not enabled on database {cfg.get('src_database')} (sys.fn_cdc_get_max_lsn() is "
                           "NULL): EXEC sys.sp_cdc_enable_db, then enable the table")
    if not row["owned"]:
        raise RuntimeError(f"capture instance {cfg.get('cdc_capture_instance')} does not capture "
                           f"{cfg['src_schema']}.{cfg['src_table']} (cdc.change_tables): "
                           "EXEC sys.sp_cdc_enable_table, or fix control.cdc_capture_instance")
    return check_lsn(row["hi"]), (check_lsn(row["lo"]) if row["lo"] else None)


def read_and_write(spark, cfg: dict, sink_fqn: str, lo: str, hi: str, slots=None, run_id=None) -> Optional[int]:
    """Read (lo, hi] and MERGE it (merge mode) or append it (append mode): ONE source read feeding one write.
    Returns rows affected or appended (None when the MERGE gives no metrics)."""
    append = ct_engine.is_append(cfg)
    query = changes_query(cfg, lo, hi, append)

    def once():
        with ct_engine._unit(slots, cfg):
            meta = ct_engine.append_meta(cfg, run_id=run_id, changes=True)
            df = ct_engine._tag(ct_engine._read(spark, cfg, query), cfg, meta)
            view = f"cdc_staged_{uuid.uuid4().hex}"
            df.createOrReplaceTempView(view)
            try:
                if append:
                    return ct_engine._insert_into(spark, sink_fqn, view, ct_engine.write_columns(cfg))
                return ct_engine.merge_collated(spark, sink_fqn, lambda c: ct_engine.merge_sql(cfg, sink_fqn, view, c))
            finally:
                spark.catalog.dropTempView(view)
    result = ct_engine.with_write_retry(once, what=f"{'append' if append else 'merge'} {sink_fqn}")
    return result if append else ct_engine._merged_rows(result)
