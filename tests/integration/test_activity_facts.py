"""Render warehouse fact SQL against the local synthetic identity/dimension chain."""
import datetime as dt
from decimal import Decimal, localcontext
import unittest
from pathlib import Path

from jinja2 import Environment, StrictUndefined

import test_customer_dimension as customer_fixture
from test_identity_bridge import digest


DBT = Path(__file__).resolve().parents[2] / "dbt_project"
COMMON = """source_occurrence_key, source_system, batch_id, contract_version,
    source_locator, source_file_sha256, source_record_ordinal, is_synthetic, ingested_at"""


class TestActivityFacts(unittest.TestCase):
    def setUp(self):
        self.fixture = customer_fixture.TestCustomerDimension()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.db = self.fixture.db
        self.db.create_function("to_char", 2, lambda instant, fmt:
            (dt.datetime(2019, 10, 1) + dt.timedelta(seconds=instant)).strftime("%Y%m%d")
            if fmt == "YYYYMMDD" else str(instant).zfill(20))
        self.db.create_function("datediff", 3, lambda unit, start, end: (end - start) * 1000000)
        self.db.execute(f"create table int_web_events ({COMMON}, event_time, event_type, product_id, price, user_session)")
        self.db.execute(f"create table int_mobile_events ({COMMON}, event_time, event_type, product_id, price, session_id)")
        self.db.execute(f"""create table int_pos_transactions ({COMMON}, transaction_time,
            product_id, store_id, quantity, unit_price, transaction_id, line_id, business_key)""")
        self.count = 0

    def add(self, source, identity, when, token=None, session="s", event_type="view",
            product=7, price=12.50, quantity=1, store="store1", tx="T", line=None, arrived=None):
        self.count += 1
        key = f"{source}-{self.count}"
        arrival = when if arrived is None else arrived
        self.fixture.fixture.add(source, identity, when, token, arrived=arrival, key=key)
        common = (key, source, "batch", "1.0", "loc:" + key, "a" * 64, self.count,
                  source != "web", arrival)
        if source == "pos":
            line = str(self.count) if line is None else line
            business = digest("fixture:pos:" + tx + ":" + line)
            model = "int_pos_transactions"
            vals = common + (when, product, store, quantity, price, tx, line, business)
        else:
            model = f"int_{source}_events"
            vals = common + (when, event_type, product, price, session)
        self.db.execute(f"insert into {model} values ({','.join('?' for _ in vals)})", vals)
        return key

    def dimensions(self):
        for dim, cols in [
            ("product","product_id, product_sk"),("channel","channel_name, channel_sk"),
            ("store","store_id, store_sk"),("date","date_key")
        ]:
            self.db.execute(f"drop table if exists dim_{dim}")
            self.db.execute(f"create table dim_{dim} ({cols})")
        products = self.db.execute("""
            select product_id from int_web_events union select product_id from int_mobile_events
            union select product_id from int_pos_transactions
        """).fetchall()
        for (p,) in products:
            self.db.execute("insert into dim_product values (?,?)", (p,digest("product:"+str(p))))
        self.db.execute("insert into dim_product values (?,?)",(None,digest("unknown:product")))
        for c in ("web","mobile","pos","crm","unknown"):
            self.db.execute("insert into dim_channel values (?,?)",(c,digest("channel:"+c)))
        for (s,) in self.db.execute("select distinct store_id from int_pos_transactions").fetchall():
            self.db.execute("insert into dim_store values (?,?)",(s,digest("pos:store:"+s)))
        self.db.execute("insert into dim_store values (?,?)",(None,digest("unknown:store")))
        self.db.executemany("insert into dim_date values (?)",[(0,),(20191001,),(20191002,),(20191003,)])

    def sql(self, path):
        macros = (DBT / "macros/resolve_activity_dimensions.sql").read_text(encoding="utf-8-sig")
        return Environment(undefined=StrictUndefined).from_string(
            macros + "\n" + (DBT / f"{path}.sql").read_text(encoding="utf-8-sig")
        ).render(ref=lambda name:name, config=lambda **kw:"",
                 identity_knowledge_cutoff=lambda:str(self.cutoff))

    def errors(self, name):
        return self.db.execute(self.sql("tests/" + name)).fetchall()

    def build(self, cutoff=10, historical=False):
        self.cutoff = cutoff
        self.fixture.build(cutoff, historical=historical)
        self.dimensions()
        for name in ("fact_events","fact_transactions","fact_sessions"):
            self.db.execute(f"drop table if exists {name}")
            self.db.execute(f"create table {name} as " + self.sql("models/core/" + name))
        for test in ("assert_activity_fact_reconciliation","assert_activity_fact_dimensions",
                     "assert_session_eligibility","assert_session_reconciliation"):
            self.assertFalse(self.errors(test), test)
        for name,key in (("fact_events","event_key"),("fact_transactions","transaction_line_key"),
                         ("fact_sessions","session_key")):
            rows = self.rows(name)
            self.assertEqual(len(rows),len({r[key] for r in rows}))

    def rows(self, name):
        return [dict(row) for row in self.db.execute("select * from " + name)]

    def event(self, key):
        return dict(self.db.execute("select * from fact_events where event_key=?",(key,)).fetchone())

    def test_empty(self):
        self.build()
        for model in ("fact_events","fact_transactions","fact_sessions"):
            self.assertEqual(self.rows(model),[])

    def test_identical_events_preserved_and_zero_price(self):
        a = self.add("web","42",2,"42",price=0)
        b = self.add("web","42",2,"42",price=0)
        self.build()
        self.assertEqual({r["event_key"] for r in self.rows("fact_events")},{a,b})
        self.assertEqual(self.rows("fact_sessions")[0]["event_count"],2)
        self.assertTrue(self.event(a)["is_zero_price"])

    def test_source_scoped_sessions(self):
        self.add("web","42",2,"42",session="same")
        self.add("mobile","42",3,None,session="same")
        self.build()
        sessions = self.rows("fact_sessions")
        self.assertEqual(len(sessions),2)
        self.assertNotEqual(sessions[0]["session_key"],sessions[1]["session_key"])

    def test_missing_sessions_retained(self):
        for value in (None,"","  "):
            self.add("web","42",2,"42",session=value)
        self.build()
        self.assertEqual(len(self.rows("fact_events")),3)
        self.assertEqual(self.rows("fact_sessions"),[])
        self.assertTrue(all(r["session_status"]=="MISSING_SESSION" for r in self.rows("fact_events")))

    def test_shared_session_excluded_despite_crm_evidence(self):
        self.fixture.crm(web="42")
        a = self.add("web","42",2,"42")
        b = self.add("web","43",3,"43")
        self.build()
        self.assertEqual(self.event(a)["session_status"],"AMBIGUOUS_SESSION")
        self.assertIsNone(self.event(b)["session_key"])
        self.assertFalse(self.rows("fact_sessions"))

    def test_session_measures_and_stable_tie_break(self):
        first = self.add("mobile","a",2,event_type="view")
        self.add("mobile","a",2,event_type="cart")
        self.add("mobile","a",5,event_type="purchase")
        self.build()
        s = self.rows("fact_sessions")[0]
        self.assertEqual((s["session_start"],s["session_end"],s["observed_duration_seconds"]),(2,5,3))
        self.assertEqual((s["view_count"],s["cart_count"],s["purchase_count"]),(1,1,1))
        self.assertEqual(s["first_event_key"],first)

    def test_customer_scd2_join_and_session_start(self):
        self.fixture.crm(web="42")
        self.fixture.crm(day=4,web="42",city="Nagpur")
        a = self.add("web","42",2,"42")
        b = self.add("web","42",4,"42")
        self.build()
        self.assertNotEqual(self.event(a)["customer_sk"],self.event(b)["customer_sk"])
        self.assertEqual(self.rows("fact_sessions")[0]["customer_sk"],self.event(a)["customer_sk"])
        self.assertEqual(self.event(a)["customer_id"], self.event(b)["customer_id"])

    def test_pos_lines_and_decimal_total(self):
        self.add("pos","P",2,quantity=3,price=125.50,tx="T",line="1")
        self.add("pos","P",2,quantity=2,price=2.25,tx="T",line="2")
        self.add("web","42",2,"42",event_type="purchase",price=500)
        self.build()
        rows = self.rows("fact_transactions")
        self.assertEqual(len(rows),2)
        self.assertEqual(sum(Decimal(str(r["line_amount"])) for r in rows),Decimal("381.00"))
        self.assertTrue(all(r["is_synthetic"] for r in rows))
        self.assertTrue(all(r["store_sk"]==digest("pos:store:store1") for r in rows))
        self.assertNotIn("line_amount",self.rows("fact_events")[0])

    def test_late_event_updates_start_without_changing_session_key(self):
        self.add("web","42",4,"42")
        self.add("web","42",2,"42",arrived=7)
        self.build(5)
        before = self.rows("fact_sessions")[0]
        self.build(7)
        after = self.rows("fact_sessions")[0]
        self.assertEqual(before["session_key"],after["session_key"])
        self.assertEqual((before["session_start"],after["session_start"]),(4,2))
        self.assertEqual(after["event_count"],2)

    def test_late_competing_session_owner_removes_session_only(self):
        first = self.add("web","42",2,"42")
        self.add("web","43",3,"43",arrived=7)
        self.build(5)
        self.assertEqual(len(self.rows("fact_sessions")),1)
        self.build(7)
        self.assertEqual(len(self.rows("fact_events")),2)
        self.assertEqual(self.event(first)["session_status"],"AMBIGUOUS_SESSION")
        self.assertFalse(self.rows("fact_sessions"))

    def test_future_activity_and_future_arrival_excluded(self):
        self.add("web","42",2,"42")
        self.add("web","42",7,"42",arrived=2)
        self.add("mobile","x",3,arrived=8)
        self.add("pos","P",4,arrived=9)
        self.build(5)
        self.assertEqual(len(self.rows("fact_events")),1)
        self.assertFalse(self.rows("fact_transactions"))

    def test_conflicted_customer_fact_uses_separate_id(self):
        self.fixture.crm()
        self.add("pos","P",2,"L")
        self.add("pos","Q",4,"L")
        self.add("pos","P",5,"L")
        self.build()
        p = [r for r in self.rows("fact_transactions") if r["source_customer_id"]=="P"]
        self.assertEqual({r["identity_status"] for r in p},{"MATCHED","CONFLICT"})
        self.assertEqual(len({r["customer_id"] for r in p}),2)

    def test_cross_midnight_session_uses_start_date(self):
        self.add("web","42",86399,"42")
        self.add("web","42",86402,"42")
        self.build(86403)
        self.assertEqual({r["date_key"] for r in self.rows("fact_events")},{20191001,20191002})
        self.assertEqual(self.rows("fact_sessions")[0]["date_key"],20191001)

    def test_replay_stable_and_historical_identity(self):
        self.fixture.crm(web="42")
        self.add("web","42",2,"42")
        self.build(4)
        before = self.rows("fact_events")
        self.build(4)
        self.assertEqual(before,self.rows("fact_events"))
        self.fixture.crm(day=3,web="42",city="Nagpur",arrived=6)
        self.build(7)
        self.build(4,historical=True)
        self.assertEqual(before,self.rows("fact_events"))

    def test_checks_detect_missing_and_wrong_dimension(self):
        key = self.add("web","42",2,"42")
        self.build()
        self.db.execute("update fact_events set customer_sk='wrong' where event_key=?",(key,))
        self.assertTrue(self.errors("assert_activity_fact_dimensions"))
        self.db.execute("delete from fact_events")
        self.assertTrue(self.errors("assert_activity_fact_reconciliation"))

    def test_checks_detect_forged_session_and_count(self):
        self.add("web","42",2,"42")
        self.build()
        self.db.execute("update fact_sessions set event_count=99")
        self.assertTrue(self.errors("assert_session_reconciliation"))
        self.db.execute("update fact_events set session_status='AMBIGUOUS_SESSION'")
        self.assertTrue(self.errors("assert_session_eligibility"))

    def test_exact_decimal_capacity_python_oracle(self):
        # SQLite cannot emulate Snowflake fixed-point precision at this bound.
        with localcontext() as ctx:
            ctx.prec = 40
            result = Decimal(2**63-1) * Decimal("9999999999999999.99")
            self.assertLess(result, Decimal(10)**36)
            self.assertEqual(result.as_tuple().exponent,-2)
