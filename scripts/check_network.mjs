// Offline dashboard contract check. Takes an optional issue directory.
import fs from 'node:fs';
import path from 'node:path';
import {createHash} from 'node:crypto';
import {gzipSync} from 'node:zlib';
import assert from 'node:assert/strict';
const root='data/prospective/volume-v1';
const folder=process.argv[2] ?? path.join(root,JSON.parse(fs.readFileSync(path.join(root,'latest.json'))).issue);
const read=name=>fs.readFileSync(path.join(folder,name));
const raw=read('manifest.json'), m=JSON.parse(raw);
assert.equal(m.schema,1);
assert.equal(m.stations.length,424);
assert.equal(new Set(m.stations.map(s=>s.id)).size,424);
assert.equal(Object.keys(m.days).length,90);
let total=0, compressed=0, count=0, elapsed=0;
for (const [date,record] of Object.entries(m.days)) {
  const bytes=read(date+'.json');
  assert.equal(createHash('sha256').update(bytes).digest('hex'),record.sha256);
  const start=performance.now(), rows=JSON.parse(bytes);
  elapsed+=performance.now()-start;
  assert.equal(rows.length,m.stations.length*24);
  let supported=0;
  for (const row of rows) {
    if(row===null) continue;
    const [expected,typical,lo,hi,n,age]=row;
    assert.equal(row.length,6);
    assert(row.every(Number.isFinite) && typical>=0 && lo>=0 && lo<=expected && expected<=hi);
    assert(n>=20 && n<=52 && age>=0 && age<364);
    supported++;
  }
  assert.equal(supported,record.supported);
  count+=supported;
  total+=bytes.length;
  compressed+=gzipSync(bytes).length;
}
assert.equal(count,m.supported);
console.log({count,total,compressed,manifest:raw.length,manifestGzip:gzipSync(raw).length,
             firstLoadGzip:gzipSync(raw).length+gzipSync(read(m.first+'.json')).length,
             parseMilliseconds:elapsed,archive:read('forecast.npz').length});
