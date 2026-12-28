import shutil
import subprocess
import unittest


@unittest.skipUnless(shutil.which("node"), "Node required to check the dashboard data contract")
class BrowserDataTests(unittest.TestCase):
    def test_destination_rollup(self):
        subprocess.run(["node", "tests/test_destinations.js"], check=True)

    def test_forecast_layers(self):
        subprocess.run(["node", "tests/test_demand_map.js"], check=True)
