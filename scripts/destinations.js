// Display groups only. All forecast keys remain individual MTA complex IDs.
const destinations = [
  {id:'penn', name:'Penn Station', ids:['318','164']},
  {id:'wtc', name:'World Trade Center / Oculus', ids:['624','328']}
];

function rollup(points, groups) {
  const available = new Set(points.map(p=>p.id));
  const parents = new Map();
  for (const group of groups) {
    if (group.ids.every(id=>available.has(id))) {
      for (const id of group.ids) parents.set(id,group);
    }
  }
  return [...new Set(points.map(p=>parents.get(p.id)||p))];
}

function destinationDemand(item, lookup) {
  const rows = (item.ids || [item.id]).map(lookup);
  if (rows.some(row=>row==null)) return null;
  const sum = index=>rows.reduce((acc,row)=>acc+row[index],0);
  const expected=sum(0), typical=sum(1);
  return {expected, typical, change:typical>0 ? expected/typical-1 : null};
}

if (typeof module !== 'undefined') module.exports={destinations,rollup,destinationDemand};
