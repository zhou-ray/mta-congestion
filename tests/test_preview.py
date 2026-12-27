import json
from pathlib import Path
import shutil
import subprocess
import unittest

import numpy as np

from scripts.departures import choose


class PreviewTests(unittest.TestCase):
    @unittest.skipUnless(shutil.which("node"), "Requires Node for browser policy comparison")
    def test_policy(self):
        template = Path("scripts/preview.html").read_text()
        fn = template[template.index("function best"):template.index("function render")]
        p = np.random.default_rng(12).random((100, 24))
        p[0] = .5
        p[1, :4] = [.5, .49, .485, -1]
        js = fn + """
const rows=JSON.parse(require('fs').readFileSync(0,'utf8'));
console.log(JSON.stringify(rows.map(row=>row.map((_,h)=>best(row,h,2,0)))));
if(best([.9,.8,.1],0,1,0)!==1 || best([.1,.8,.9],1,2,1)!==1 ||
   best([.9,.1],0,0,0)!==0) process.exit(1);
"""
        result = subprocess.check_output(["node","-e",js], input=json.dumps(p.tolist()), text=True)
        np.testing.assert_array_equal(json.loads(result), choose(np.where(p<0,np.nan,p),.005))
