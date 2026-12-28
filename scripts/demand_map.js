// Fixed scales preserve visual comparisons across forecast dates and filters.
const layers = {
  entries: {title:'Expected entries', colors:['#91cfc8','#3ead9f','#087e78','#00525b','#083645'],
    breaks:[100,500,1500,4000],labels:['<100','100+','500+','1.5k+','4k+']},
  change: {title:'vs. typical', colors:['#255896','#73a8d1','#c4c9cd','#eea652','#b3381c'],
    breaks:[-.25,-.05,.05,.25],labels:['<−25%','−25 to −5%','±5%','+5 to +25%','≥+25%']},
  width: {title:'Uncertainty', colors:['#cbbfe8','#a28bd1','#7e5db7','#593991','#371761'],
    breaks:[50,150,400,1000],labels:['<50','50+','150+','400+','1k+']}
};

const aggregate = typeof module==="undefined"?destinationDemand:require("./destinations.js").destinationDemand;

function volume(item,lookup) {
  const base=aggregate(item,lookup);
  if(!base)return null;
  if(item.ids)return base;
  const [, ,lo,hi,n,age]=lookup(item.id);
  return {...base,lo,hi,n,age,width:hi-lo};
}

function marker(value,layer) {
  const metric=layer==='entries'?value?.expected:value?.[layer];
  if(metric==null)return {color:'#566471',radius:3,opacity:.38};
  const spec=layers[layer], bin=spec.breaks.filter(b=>metric>=b).length;
  return {color:spec.colors[bin],radius:layer==='change'?5:3+bin*2,opacity:.93};
}

function startForecast(){
  document.querySelector('main').insertAdjacentHTML('beforebegin',`
    <div id="forecastControls">
      <div class="row"><select id="date" aria-label="Forecast date"></select>
      <button id="previous" aria-label="Previous hour">‹</button>
      <select id="hour" aria-label="New York hour"></select>
      <button id="next" aria-label="Next hour">›</button>
      <button id="play" disabled>Play</button></div>
      <div id="layers"></div>
      <small id="source"></small>
    </div>`);
  el('map').insertAdjacentHTML('afterend','<div id="legend"></div>');
  el('search').insertAdjacentHTML('beforebegin','<div id="context" role="status"></div>');
  el('search').after(el('pins'));
  document.querySelector('header').insertAdjacentHTML('beforeend','<button id="findStation">Find a station</button>');
  el('findStation').onclick=()=>{
    el('search').focus({preventScroll:true});
    el('search').scrollIntoView({block:'start'});
  };
  const dates=Object.keys(issue.days), date=el('date'), hour=el('hour');
  const index=new Map(issue.stations.map((p,i)=>[p.id,i]));
  if(index.size!==points.length||points.some(p=>!index.has(p.id)))throw Error('Station IDs differ');
  const localDate=new Intl.DateTimeFormat('sv-SE',{timeZone:issue.timezone});
  const today=localDate.format(new Date());
  const time=h=>(h%12||12)+(h<12?' AM':' PM');
  const number=x=>Math.round(x).toLocaleString('en-US');
  const pct=x=>x==null?'Unavailable':(x>0?'+':'')+(100*x).toFixed(1)+'%';
  for(const d of dates)date.add(new Option(new Date(d+'T12:00Z').toLocaleDateString('en-US',
    {timeZone:issue.timezone,weekday:'short',month:'short',day:'numeric',year:'numeric'}),d));
  date.value=dates.find(d=>d>=today)||dates[0];
  for(let h=0;h<24;h++)hour.add(new Option(time(h),h));
  hour.value='8';
  let rows=null,request=0,layer='entries',failed=false;
  const cache=new Map();
  const lookup=id=>rows?.[24*index.get(id)+Number(hour.value)];
  const values=new Map();
  function summaryText(p){
    const v=values.get(p.id);
    if(!rows)return '';
    if(!v)return 'Unavailable';
    const text=layer==='width'?(v.width==null?'See individual ranges':number(v.width)+' entries wide'):
      layer==='change'?pct(v.change)+' vs. typical':number(v.expected)+' expected entries';
    return text;
  }
  function summary(p){
    return '<small class="summary">'+summaryText(p)+'</small>';
  }
  function card(p){
    const v=values.get(p.id);
    if(!v)return '<p>'+(failed?'Forecast failed to load.':!rows?'Loading…':'No supported forecast for this hour.')+'</p>';
    return `<div class="forecast"><small>Expected entries · ${time(+hour.value)} ET</small>
      <div class="row"><strong>${number(v.expected)}</strong><b>${pct(v.change)} vs. typical</b></div>
      <div class="row">Typical for this hour <b>${number(v.typical)}</b></div>
      ${p.ids?'<small>Both complexes combined. Ranges apply individually.</small>':
      '<div class="row">90% prediction interval <b>'+number(v.lo)+'–'+number(v.hi)+'</b></div><small>'+v.n+' matching hours in the last 52 available weeks</small>'}
      </div>`;
  }
  function context(list){
    const visible=list.map(p=>values.get(p.id)).filter(Boolean);
    const sum=k=>visible.reduce((a,v)=>a+v[k],0);
    const typical=sum('typical'), expected=sum('expected');
    el('context').innerHTML=failed?'Forecast unavailable. <button id="retry">Retry</button>':!rows?'Loading forecast…':
      !visible.length?(list.length?'No forecast for this local hour.':'No matching stations.'):
      `<strong>${number(expected)} expected entries</strong><br>${typical?pct(expected/typical-1)+' vs. typical · ':''}${visible.length} of ${list.length} complexes<br><small>Station entries do not measure train crowding.</small>`;
    if(failed)el('retry').onclick=loadDay;
  }
  function compare(hourOnly=false){
    const panel=el('pins');
    if(!pins.size){panel.replaceChildren();return}
    const colors=['#00746e','#b54c14','#6442ac'];
    const relative=layer==='change';
    const metric=v=>relative?v?.change:v?.expected;
    const format=v=>metric(v)==null?'Unavailable':relative?pct(v.change):number(v.expected);
    const current=+hour.value;
    const heading=(relative?'Change vs. typical':'Expected entries')+' · '+time(current)+' ET';
    const counts=v=>v?(relative?format(v)+' · ':'')+number(v.expected)+' expected · '+number(v.typical)+' typical':'Unavailable';
    const chart=panel.querySelector('.daily');
    if(hourOnly && chart){
      // Keep the plotted day and focused controls in place between hours.
      panel.querySelector('h2').textContent=heading;
      panel.querySelectorAll('[data-pin]').forEach(b=>{
        b.querySelector('small').textContent=counts(values.get(b.dataset.pin));
      });
      chart.querySelector('rect').setAttribute('x',12*current);
      chart.querySelectorAll('circle').forEach(dot=>dot.setAttribute('r',+dot.dataset.hour===current?4:1.6));
      chart.querySelectorAll('button').forEach(b=>b.setAttribute('aria-pressed',+b.dataset.hour===current));
      return;
    }
    const series=[...pins].map((p,i)=>({
      p,color:colors[i],name:esc(pinName(p)).replaceAll('"','&quot;'),
      day:Array.from({length:24},(_,h)=>aggregate(p,id=>rows?.[24*index.get(id)+h]))
    }));
    const peak=Math.max(relative ? .01 : 1,...series.flatMap(s=>s.day.map(v=>Math.abs(metric(v)??0))));
    const scale=relative?'±'+(100*peak).toFixed(1)+'% · Dashed line = typical':'0 – '+number(peak)+' entries';
    const labels=series.map(({p,color,name,day})=>{
      return `<button class="station" data-pin="${p.id}" style="border-left:4px solid ${color}" aria-label="Unpin ${name}">${name} ×
        <small>${counts(day[current])}</small></button>`;
    });
    const x=h=>6+h*12, y=v=>relative?52-46*v/peak:98-92*v/peak;
    const curves=series.map(({day,color})=>{
      const samples=day.map(metric);
      const path=samples.map((v,h)=>v!=null?(samples[h-1]!=null?'L':'M')+x(h)+' '+y(v):'').join(' ');
      return `<path d="${path}" fill="none" stroke="${color}" stroke-width="2"/>`+
        samples.map((v,h)=>v!=null?`<circle data-hour="${h}" cx="${x(h)}" cy="${y(v)}" r="${h===current?4:1.6}" fill="${color}"/>`:'').join('');
    });
    const hours=Array.from({length:24},(_,h)=>{
      const hint=time(h)+' ET · '+series.map(s=>s.name+' '+format(s.day[h])).join(' · ');
      return `<button data-hour="${h}" title="${hint}" aria-label="${hint}" aria-pressed="${h===current}"></button>`;
    });
    panel.innerHTML=`<h2>${heading}</h2>${labels.join('')}`+
      (rows?`<small>${scale} · Select an hour</small>
      <div class="daily"><svg viewBox="0 0 288 104" aria-hidden="true">
      <rect x="${12*current}" width="12" height="104" fill="#dce8ee"/>
      ${relative?'<line x1="0" x2="288" y1="52" y2="52" stroke="#556774" stroke-dasharray="4 3"/>':''}
      ${curves.join('')}</svg>${hours.join('')}</div>
      <div class="ticks"><span>12 AM</span><span>6 AM</span><span>Noon</span><span>6 PM</span></div>`:'');
  }
  el('pins').addEventListener('click',e=>{
    const h=e.target.dataset.hour;
    if(h===undefined)return;
    selectHour(h);
    el('pins').querySelector('[aria-pressed=true]').focus({preventScroll:true});
  });
  demand={compare,summary,card,context,individual:()=>layer==='width',symbol:p=>marker(values.get(p.id),layer)};
  const play=el('play');
  let timer=null;
  function pause(){
    clearInterval(timer);
    timer=null;
    play.textContent='Play';
  }
  function selectHour(h){
    pause();
    hour.value=h;
    draw(true);
  }
  play.onclick=()=>{
    if(timer!==null)return pause();
    if(+hour.value===23)selectHour(0);
    play.textContent='Pause';
    timer=setInterval(()=>{
      hour.selectedIndex++;
      if(+hour.value===23)pause();
      draw(true);
    },750);
  };
  document.addEventListener('visibilitychange',()=>{if(document.hidden)pause()});
  const stationPane=map.getPane('stations');
  // Never tween projected positions when the map moves.
  map.on('movestart',()=>stationPane.classList.remove('hour-step'));
  function draw(hourOnly=false){
    stationPane.classList.toggle('hour-step',hourOnly);
    play.disabled=!rows;
    values.clear();
    if(rows)for(const p of items)values.set(p.id,volume(p,lookup));
    const spec=layers[layer];
    for(const b of el('layers').children)b.setAttribute('aria-pressed',b.dataset.layer===layer);
    el('legend').innerHTML='<b>'+({entries:'Entries',width:'90% range width',change:'Change from typical'})[layer]+'</b> '+
      spec.labels.map((l,i)=>'<span><i style="background:'+spec.colors[i]+'"></i>'+l+'</span>').join('')+
      '<span><i style="background:#566471;opacity:.38"></i>N/A</span>';
    const replay=date.value<today?'Historical replay · ':'';
    el('source').textContent=replay+'New York time · Issued '+issue.issued.slice(0,10)+' · Data through '+issue.cutoff;
    el('previous').disabled=+hour.value===0;el('next').disabled=+hour.value===23;
    if(hourOnly){
      // An hour change leaves the search results, order and expanded groups intact.
      for(const node of el('results').querySelectorAll('.summary')){
        const id=node.closest('[data-id]').dataset.id;
        node.textContent=summaryText({id});
      }
      style();
      context(matches);
    }else{
      const scroll=document.querySelector('aside').scrollTop;
      const open=[...el('results').querySelectorAll('details')].map(d=>d.open);
      refresh(false,true);
      el('results').querySelectorAll('details').forEach((d,i)=>d.open=!!open[i]);
      document.querySelector('aside').scrollTop=scroll;
    }
    compare(hourOnly);
    if(selected)detail(selected);
    map.invalidateSize();
  }
  async function loadDay(){
    pause();
    const token=++request, day=date.value;
    document.title='Loading forecast';
    failed=false;rows=cache.get(day);draw();
    if(rows){document.title='NYC Subway Demand · Forecast ready';return;}
    const script=document.createElement('script');
    try{
      await new Promise((resolve,reject)=>{
        script.onload=resolve;script.onerror=reject;
        script.src=issue.folder+'/'+day+'.js';document.head.append(script);
      });
      const raw=script.payload;
      const digest=await crypto.subtle.digest('SHA-256',new TextEncoder().encode(raw));
      const hash=Array.from(new Uint8Array(digest),b=>b.toString(16).padStart(2,'0')).join('');
      if(hash!==issue.days[day].sha256)throw Error('Day checksum mismatch');
      const data=JSON.parse(raw);
      if(data.length!==index.size*24)throw Error('Unexpected grid length');
      if(token!==request)return;
      cache.set(day,data);
      if(cache.size>3)cache.delete(cache.keys().next().value);
      rows=data;
    }catch(error){
      if(token!==request)return;
      failed=true;console.error(error);
    }finally{script.remove()}
    draw();
    document.title=failed?'Forecast unavailable':'NYC Subway Demand · Forecast ready';
  }
  for(const [key,spec] of Object.entries(layers)){
    const btn=document.createElement('button');btn.textContent=spec.title;btn.dataset.layer=key;
    btn.onclick=()=>{layer=key;draw()};el('layers').append(btn);
  }
  hour.onchange=()=>selectHour(hour.value);date.onchange=loadDay;
  el('previous').onclick=()=>selectHour(+hour.value-1);
  el('next').onclick=()=>selectHour(+hour.value+1);
  map.invalidateSize();refresh();loadDay();
}
if(typeof module!=='undefined')module.exports={volume,marker};
else startForecast();
