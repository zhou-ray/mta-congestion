import csv
from pathlib import Path
import unittest

from scripts.transit_geo import route, services, PENN


class TransitGeoTests(unittest.TestCase):
    def test_service_identity(self):
        for boro, raw in [("Bk","SF"),("Q","SR"),("M","ST")]:
            self.assertEqual(services(dict(borough=boro,daytime_routes="S")), [route(raw)])
        self.assertEqual(route("5 Peak"), "5")
        self.assertEqual(route("A"), "A")

    def test_distinct_labels(self):
        with Path("results/geography/duplicates.csv").open() as f:
            rows = list(csv.DictReader(f))
        self.assertEqual(len(rows), 132)
        self.assertEqual(len({p["name"] for p in rows}), 53)
        labels = {(p["name"],p["avenue"] or p["area"],p["line"],p["borough"],p["routes"]) for p in rows}
        self.assertEqual(len(labels),len(rows))
        penn = {p["id"]:p["avenue"] for p in rows if p["name"]=="34 St-Penn Station"}
        self.assertEqual(penn, PENN)
        self.assertEqual(penn, {"164":"8th Ave","318":"7th Ave"})
