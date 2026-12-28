import csv
from pathlib import Path
import unittest

from scripts.transit_geo import route, services, PENN


class TransitGeoTests(unittest.TestCase):
    def test_street_groups(self):
        from scripts.transit_geo import street_layer
        geom = {"coordinates": [[[-74, 40.7], [-73.97, 40.71]]]}
        local, wide = street_layer([dict(the_geom=geom, streetwidth=w) for w in (30, 54, 55)])
        self.assertEqual(local["offsets"], [[0, 0, 1000, 3000]] * 2)
        self.assertFalse(local["wide"])
        self.assertTrue(wide["wide"])
        self.assertEqual(local["bounds"], [[40.7, -74], [40.71, -73.97]])

    def test_street_offsets_roundtrip(self):
        from scripts.transit_geo import street_layer
        path = [[-73.98403, 40.75419], [-73.98431, 40.75487], [-73.98391, 40.75402]]
        group, = street_layer([{"the_geom":{"coordinates":[path]}}])
        south, west = group["bounds"][0]
        coords = group["offsets"][0]
        decoded = [[round(west+x/1e5, 5), round(south+y/1e5, 5)]
                   for y, x in zip(coords[::2], coords[1::2])]
        self.assertEqual(decoded, path)

    def test_park_detail_levels(self):
        from scripts.transit_geo import park_level
        self.assertEqual([park_level(n) for n in (1, 5, 39, 40, 800)], [14,12,12,10,10])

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

    def test_aliases_are_search_terms_only(self):
        from scripts.transit_geo import aliases, LANDMARKS
        self.assertEqual(set(LANDMARKS["MSG"]), set(PENN))
        self.assertEqual(set(LANDMARKS["Oculus"]), {"328", "624"})
        row = dict(complex_id="611", constituent_station_names="Times Sq-42 St; 42 St-Port Authority Bus Terminal")
        terms = aliases(row)
        for term in ["Times Sq-42 St", "Port Authority", "Times Square"]:
            self.assertIn(term, terms)
        self.assertNotIn("Penn Station", terms)
