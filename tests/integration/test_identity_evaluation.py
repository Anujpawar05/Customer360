"""Held-out generated synthetic entities: score actual rendered bridge SQL."""
import itertools
import json
import random
import re
import unittest
from collections import Counter

import test_identity_bridge as bridge_fixture
from src.validation.identity_metrics import score_identity_pairs


class TestIdentityMetrics(unittest.TestCase):
    def test_inferred_and_wrong_pairs(self):
        a, b, c, d = ("crm", "1"), ("web", "1"), ("pos", "1"), ("mobile", "1")
        r = score_identity_pairs({a:"A", b:"A", c:"A", d:"D"},
                                 {a:"X", b:"X", c:"Y", d:"X"})
        self.assertEqual((r["tp"], r["fp"], r["fn"]), (1,2,2))
        self.assertEqual(r["by_source_pair"]["web:mobile"]["fp"], 1)
        self.assertFalse(r["passes_thresholds"])

    def test_abstentions_and_undefined_denominators(self):
        a, b = ("crm","A"), ("pos","B")
        r = score_identity_pairs({a:"t",b:"t"}, {a:None,b:None})
        self.assertEqual((r["tp"], r["fn"], r["precision"], r["recall"]), (0,1,None,0))
        self.assertFalse(r["passes_thresholds"])
        r = score_identity_pairs({a:"a",b:"b"}, {a:"a",b:"b"})
        self.assertIsNone(r["recall"])
        self.assertFalse(r["passes_thresholds"])

    def test_same_source_pairs_excluded(self):
        a,b,c = ("pos","A"),("pos","B"),("crm","C")
        r = score_identity_pairs({a:"t",b:"t",c:"t"}, {a:"p",b:"p",c:"p"})
        self.assertEqual(r["tp"],2)

    def test_reject_missing_unknown_or_invalid_population(self):
        for truth, pred in [
            ({},{}), ({("pos","A"):"x"},{}),
            ({("unknown","A"):"x"},{("unknown","A"):"x"}),
            ({("pos","A"):None},{("pos","A"):"x"}),
            ({("pos","A"):"x"},{("pos","A"):""}),
        ]:
            with self.subTest(truth=truth), self.assertRaises(ValueError):
                score_identity_pairs(truth,pred)

    def test_aggregate_matches_brute_force_oracle(self):
        rng=random.Random(6208)
        sources=("crm","web","pos","mobile")
        for _ in range(50):
            keys=[(s,str(i)) for s in sources for i in range(5)]
            truth={k:str(rng.randrange(5)) for k in keys}
            pred={k:rng.choice([None,"a","b","c","d"]) for k in keys}
            pairs=[(a,b) for a,b in itertools.combinations(keys,2) if a[0]!=b[0]]
            actual={(a,b) for a,b in pairs if truth[a]==truth[b]}
            predicted={(a,b) for a,b in pairs if pred[a] is not None and pred[a]==pred[b]}
            r=score_identity_pairs(truth,pred)
            self.assertEqual((r["tp"],r["fp"],r["fn"]),
                             (len(actual&predicted),len(predicted-actual),len(actual-predicted)))


class TestHeldOutIdentityEvaluation(unittest.TestCase):
    def setUp(self):
        self.fixture=bridge_fixture.TestIdentityBridge()
        self.fixture.setUp()
        self.addCleanup(self.fixture.doCleanups)
        self.db=self.fixture.db
        self.db.create_function("chr",1,chr)
        self.db.create_function("regexp_replace",3,lambda v,p,r: None if v is None else re.sub(p.replace("[[:space:]]",r"\s"),r,v))
        self.db.create_function("regexp_like",2,lambda v,p: bool(re.fullmatch(p.replace("[[:space:]]",r"\s").replace("[:space:]",r"\s"),v)) if v is not None else None)
        self.fields={
            "crm":("crm_customer_id","web_user_id","loyalty_id","email","updated_at"),
            "web":("user_id","event_time"),
            "pos":("pos_customer_id","loyalty_id","transaction_time"),
            "mobile":("app_user_id","email","event_time")
        }
        self.tables={"crm":"int_crm_versions","web":"int_web_events","pos":"int_pos_transactions","mobile":"int_mobile_events"}
        self.metadata=("source_system","source_occurrence_key","ingested_at","is_synthetic","contract_version","batch_id","source_locator")
        for source,fields in self.fields.items():
            self.db.execute("create table "+self.tables[source]+" ("+",".join(fields+self.metadata)+")")
        self.serial=0
        self.truth={}
        self.scenarios={}

    def observe(self,source,values,arrived=1):
        self.serial+=1
        record=tuple(values)+(source,str(self.serial),arrived,source!="web","1.0","batch","fixture")
        self.db.execute("insert into "+self.tables[source]+" values ("+",".join("?" for _ in record)+")",record)

    def label(self,source,identity,entity,scenario):
        key=(source,str(identity))
        self.assertNotIn(key,self.truth)
        self.truth[key]=entity
        self.scenarios[key]=scenario

    def crm(self,i,entity,scenario,web=None,loyalty=None,email=None,day=1,arrived=1):
        self.label("crm",i,entity,scenario)
        self.observe("crm",(i,web,loyalty,email,day),arrived)

    def pos(self,i,entity,scenario,token,day=3,arrived=3):
        self.label("pos",i,entity,scenario)
        self.observe("pos",(i,token,day),arrived)

    def populate(self):
        # Fixed generated holdout, disjoint from the earlier hand-written
        # fixture identities. Ground truth follows assigned entity labels,
        # never inferred from a token or returned match.
        for i in range(100):
            entity=f"holdout-person-{i}"
            crm,web,pos,mobile=f"H-C-{i}",800000+i,f"H-P-{i}",f"H-M-{i}"
            loyalty=f"H-L-{i}"
            email=f"holdout{i}@example.invalid"
            scenario="formatting" if i%5==0 else "exact"
            self.crm(crm,entity,scenario,web,loyalty,email)
            self.label("web",web,entity,scenario)
            self.observe("web",(web,3),3)
            self.pos(pos,entity,scenario," "+loyalty+" " if scenario=="formatting" else loyalty)
            self.label("mobile",mobile,entity,scenario)
            self.observe("mobile",(mobile," "+email.upper()+" " if scenario=="formatting" else email,3),3)
            self.observe("web",(web,4),4)  # occurrence replay must not inflate pair counts

        self.crm("H-missing","person-missing","missing",loyalty="H-missing-L")
        self.pos("H-P-missing","person-missing","missing",None)
        for i in range(2):
            self.crm(f"H-amb-{i}",f"person-amb-{i}","ambiguous",loyalty="H-amb-L")
        self.pos("H-P-amb","person-amb-0","ambiguous","H-amb-L")
        self.crm("H-shared","person-shared","shared",loyalty="H-shared-L")
        self.pos("H-P-shared-1","person-shared","shared","H-shared-L")
        self.pos("H-P-shared-2","other-shared","shared","H-shared-L",day=4,arrived=4)
        self.crm("H-contr-A","person-contr-A","contradictory",loyalty="H-contr-LA")
        self.crm("H-contr-B","person-contr-B","contradictory",loyalty="H-contr-LB")
        self.pos("H-P-contr","person-contr-A","contradictory","H-contr-LA")
        self.observe("pos",("H-P-contr","H-contr-LB",4),4)
        self.crm("H-late","person-late","late")
        self.pos("H-P-late","person-late","late","H-late-L")
        self.observe("crm",("H-late",None,"H-late-L",None,2),12)
        self.pos("H-only","person-pos-only","unmatched","H-no-owner")
        self.label("mobile","H-only","person-mobile-only","unmatched")
        self.observe("mobile",("H-only","unlinked@example.invalid",3),3)

    def predictions(self,known,activity=5):
        rows=self.db.execute("""select source_system,source_customer_id,customer_id,match_status
            from bridge_customer_identity
            where valid_from<=? and (valid_to is null or ?<valid_to)
              and known_from<=? and (known_to is null or ?<known_to)""",
            (activity,activity,known,known)).fetchall()
        prediction={(r[0],r[1]):r[2] for r in rows}
        self.assertEqual(len(prediction),len(rows))
        self.assertEqual(set(prediction),set(self.truth))
        # Every disputed member is a unique provisional identity.
        counts=Counter(prediction.values())
        self.assertTrue(all(counts[r[2]]==1 for r in rows if r[3]=="CONFLICT"))
        return prediction

    def test_held_out_temporal_pairwise_evaluation(self):
        self.populate()
        self.db.execute("drop table int_identity_evidence")
        self.fixture.cutoff=10
        self.db.execute("create table int_identity_evidence as "+self.fixture.sql("models/integration/int_identity_evidence"))
        self.fixture.build(10)
        early=self.predictions(10)
        before=score_identity_pairs(self.truth,early)
        self.fixture.build(12)
        final=self.predictions(12)
        after=score_identity_pairs(self.truth,final)
        self.assertEqual(self.predictions(10),early)
        self.assertEqual(self.fixture.build(12),0)
        self.assertEqual(self.predictions(12),final)
        self.assertEqual((before["tp"],before["fp"],before["fn"]),(600,0,5))
        self.assertEqual((after["tp"],after["fp"],after["fn"]),(601,0,4))
        self.assertTrue(before["passes_thresholds"] and after["passes_thresholds"])
        by_scenario={}
        for scenario in sorted(set(self.scenarios.values())):
            t={k:v for k,v in self.truth.items() if self.scenarios[k]==scenario}
            p={k:final[k] for k in t}
            by_scenario[scenario]=score_identity_pairs(t,p)
        for name in ("missing","ambiguous","shared","contradictory"):
            self.assertEqual(by_scenario[name]["fn"],1)
            self.assertEqual(by_scenario[name]["fp"],0)
        self.assertEqual(by_scenario["late"]["tp"],1)
        self.assertEqual(by_scenario["unmatched"]["linked_identities"],0)
        print(json.dumps({"scope":"generated synthetic holdout; SQLite rendered SQL, not Snowflake",
                          "activity_time":5,"knowledge_10":before,"knowledge_12":after,
                          "scenarios_at_12":{name:{k:r[k] for k in ("tp","fp","fn","precision","recall","identities","linked_identities","unresolved_identities","coverage")} for name,r in by_scenario.items()}},indent=2))


if __name__=="__main__":
    unittest.main()
