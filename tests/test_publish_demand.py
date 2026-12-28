import base64
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
from scripts import publish_demand as publish

class Publication(unittest.TestCase):
    def test_retention(self):
        blob = b'test'
        digest = publish.sha(blob)
        pointer = {'asset_id':5,'sha256':digest}
        active = {'content':base64.b64encode(json.dumps(pointer).encode())}
        rows = [dict(tag_name=f'dashboard-input-2027010{i}',draft=False,
                     assets=[dict(id=i,name=f'dashboard-2027010{i}.zip')]) for i in range(1,6)]
        rows.append(dict(tag_name='unrelated'))
        files = {Path(k):digest for k in ('index.html','days/first.json','days/last.json')}
        for valid in (True,False):
            with self.subTest(valid=valid), tempfile.TemporaryDirectory() as tmp:
                from contextlib import chdir
                with chdir(tmp), patch.object(publish,'api',side_effect=lambda path,*a: active if path==publish.POINTER else rows), patch.object(publish,'validated',return_value=files), patch.object(publish,'gh',return_value=blob) as gh, patch.object(publish,'urlopen',side_effect=lambda *a,**kw:io.BytesIO(blob if valid else b'old')), patch.object(publish.time,'sleep'):
                    Path('dashboard-20270105.zip').touch()
                    if valid:
                        publish.cleanup()
                    else:
                        with self.assertRaises(RuntimeError):
                            publish.cleanup()
                    deleted = [c.args[2] for c in gh.call_args_list if c.args[:2]==('release','delete')]
                    self.assertEqual(deleted,[rows[i]['tag_name'] for i in (1,0)] if valid else [])
