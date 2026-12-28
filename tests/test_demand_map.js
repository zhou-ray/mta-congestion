const assert = require('node:assert/strict');
const {volume,marker} = require('../scripts/demand_map.js');
const {destinations} = require('../scripts/destinations.js');
const entries = {
  '318':[4757.8,5510.1,4094,5422,52,2],
  '164':[4400.6,4983.4,3737,5065,52,2],
  '610':[8598,9144,7300,9896,52,2]
};
const lookup = id=>entries[id];
const penn=volume(destinations[0],lookup);
assert.equal(Math.round(penn.expected),9158);
assert.equal((100*penn.change).toFixed(1),'-12.7');
assert.equal(penn.width,undefined);
assert.equal(volume({id:'610'},lookup).width,2596);
assert.equal(volume(destinations[1],lookup),null);
assert.equal(volume({id:'610'},()=>[0,0,0,3,20,0]).change,null);
assert.notEqual(marker({expected:0},'entries').color,marker(null,'entries').color);
assert.notEqual(marker({change:-.2},'change').color,marker({change:.2},'change').color);
assert.equal(marker(penn,'width').color,marker(null,'width').color);

const {calendarMonth,networkVolume}=require('../scripts/demand_map.js');
const feb=calendarMonth('2028-02',new Set(['2028-02-01','2028-02-29']));
assert.equal(feb.length,29);
assert.equal(feb[0].column,3);
assert.equal(feb[1].enabled,false);
assert.equal(feb[28].enabled,true);
assert.equal(calendarMonth('2027-02',new Set()).length,28);
assert.equal(networkVolume(['610','absent'],lookup).expected,8598);
assert.equal(networkVolume(['absent'],lookup),null);

const {sharedView}=require('../scripts/demand_map.js');
const dates=['2026-12-28'], ids=new Set(['penn','610','164','318']);
assert.deepEqual(sharedView(new URLSearchParams(
  'station=610&date=2026-12-28&hour=0&layer=change&pins=penn,610,penn,164,318'),dates,ids),
  {station:'610',date:dates[0],hour:'0',layer:'change',pins:['penn','610','164']});
assert.deepEqual(sharedView(new URLSearchParams(
  'station=bad&date=old&hour=24&layer=constructor&pins=missing'),dates,ids),
  {station:null,date:null,hour:'8',layer:'entries',pins:[]});
