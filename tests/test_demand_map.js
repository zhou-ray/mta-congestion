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
