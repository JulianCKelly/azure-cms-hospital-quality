"""Offline contracts. No cloud account or third-party dependencies required."""
import ast
import json
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest

from demo import SAMPLE, load

ROOT = Path(__file__).resolve().parent
DAY = "2026-12-17"


class Contracts(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        work = TemporaryDirectory()
        self.addCleanup(work.cleanup)
        self.path = Path(work.name) / "hospital.csv"

    def batch(self, *rows, day=DAY):
        self.path.write_text("\n".join([SAMPLE.read_text().splitlines()[0], *rows])+"\n")
        return load(self.db, self.path, day)

    def test_rated_denominator(self):
        gold = load(self.db, SAMPLE, DAY)
        ca, il, pr = gold["state"]
        self.assertEqual((ca["rated"], ca["unrated"], ca["pct_rated_4_or_5"]), (1, 1, 100))
        self.assertEqual(il["pct_rated_4_or_5"], 50)
        self.assertIsNone(pr["pct_rated_4_or_5"])
        self.assertIsNone(pr["mean_rating"])
        for results in gold.values():
            self.assertEqual(sum(x["facilities"] for x in results), 5)
            self.assertEqual(sum(x["rated"] for x in results), 3)

    def test_replay(self):
        self.assertEqual(load(self.db, SAMPLE, DAY), load(self.db, SAMPLE, DAY))
        self.assertEqual(self.db.execute("select count(*) from bronze").fetchone()[0], 5)
        self.assertEqual(self.db.execute("select min(facility_id) from silver").fetchone()[0], "000001")

    def test_backfill_does_not_regress(self):
        self.batch("001,IL,Public,4")
        self.batch("001,IL,Public,2", day="2026-12-01")
        self.assertEqual(self.db.execute("select rating from silver").fetchone(), (4,))
        self.batch("001,IL,Public,5", day="2026-12-18")
        self.assertEqual(self.db.execute("select rating from silver").fetchone(), (5,))

    def test_same_day_correction_requires_review(self):
        self.batch("001,IL,Public,4")
        with self.assertRaises(ValueError):
            self.batch("001,IL,Public,5")
        self.assertEqual(self.db.execute("select rating from silver").fetchone(), (4,))

    def test_invalid_inputs(self):
        for row in (",CA,Public,4", "123,CA,Public,6", "123,,Public,4", "123,CA", "123,CA,P,?"):
            with self.subTest(row=row), self.assertRaises(ValueError):
                self.batch(row)
        with self.assertRaises(ValueError):
            self.batch()

    def test_conflicting_duplicates(self):
        with self.assertRaises(ValueError):
            self.batch("001,CA,Public,1", "001,CA,Public,4")

    def test_exact_duplicates(self):
        self.assertEqual(self.batch("001,CA,P,3","001,CA,P,3")["state"][0]["facilities"],1)

    def test_schema_drift(self):
        self.path.write_text("Facility ID,State\n001,IL\n")
        with self.assertRaises(ValueError):
            load(self.db, self.path, DAY)

    def test_adf_reference_contract(self):
        ds = json.loads((ROOT / "adf_dataset.json").read_text())
        pipe = json.loads((ROOT / "adf_pipeline.json").read_text())
        copy, = pipe["properties"]["activities"]
        self.assertEqual(copy["policy"]["retry"], 2)
        self.assertEqual(ds["properties"]["type"], "Binary")
        for side, container in [("inputs", "landing"), ("outputs", "bronze")]:
            binding, = copy[side]
            self.assertEqual(binding["referenceName"], ds["name"])
            self.assertEqual(set(binding["parameters"]), set(ds["properties"]["parameters"]))
            self.assertEqual(binding["parameters"]["container"], container)
        self.assertIn("load_date=", copy["outputs"][0]["parameters"]["folder"]["value"])

    def test_notebook_syntax(self):
        for name in ["01_bronze_to_silver.py", "02_silver_to_gold.py"]:
            ast.parse((ROOT / name).read_text())
