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

function networkVolume(ids,lookup){
  const supported=ids.filter(id=>lookup(id)!=null);
  return supported.length?aggregate({ids:supported},lookup):null;
}

function calendarMonth(month,available){
  const first=new Date(month+'-01T00:00Z');
  const count=new Date(Date.UTC(first.getUTCFullYear(),first.getUTCMonth()+1,0)).getUTCDate();
  return Array.from({length:count},(_,i)=>{
    const day=month+'-'+String(i+1).padStart(2,'0');
    return {day,enabled:available.has(day),column:(first.getUTCDay()+i)%7+1};
  });
}

function setupCalendar(date,dates,today,pause,initial){
  const available=new Set(dates);
  const months=[...new Set(dates.map(d=>d.slice(0,7)))];
  const dialog=el('calendar');
  const label=d=>new Date(d+'T12:00Z').toLocaleDateString('en-US',
    {timeZone:'UTC',weekday:'short',month:'short',day:'numeric',year:'numeric'});
  function pick(day){
    date.value=day;
    date.textContent=label(day);
    date.setAttribute('aria-label','Forecast date, '+label(day));
  }
  function render(i){
    const month=months[i];
    el('month').textContent=new Date(month+'-01T12:00Z').toLocaleDateString('en-US',
      {month:'long',year:'numeric',timeZone:'UTC'});
    el('backMonth').disabled=i===0;
    el('forwardMonth').disabled=i===months.length-1;
    el('backMonth').onclick=()=>render(i-1);
    el('forwardMonth').onclick=()=>render(i+1);
    el('days').innerHTML=calendarMonth(month,available).map(({day,enabled,column})=>
      `<button data-day="${day}" style="grid-column:${column}" aria-label="${label(day)}"
        aria-pressed="${day===date.value}" ${enabled?'':'disabled'}>${Number(day.slice(-2))}</button>`).join('');
  }
  const tomorrow=new Date(today+'T12:00Z');
  tomorrow.setUTCDate(tomorrow.getUTCDate()+1);
  for(const [id,day] of [['today',today],['tomorrow',tomorrow.toISOString().slice(0,10)]]){
    el(id).dataset.day=day;
    el(id).hidden=!available.has(day);
  }
  pick(initial||dates.find(d=>d>=today)||dates[0]);
  date.onclick=()=>{
    pause();
    render(months.indexOf(date.value.slice(0,7)));
    dialog.showModal();
    el('days').querySelector('[aria-pressed=true]').focus();
  };
  dialog.onclick=e=>{
    if(e.target===dialog || e.target.id==='closeCalendar')dialog.close();
    const day=e.target.dataset.day;
    if(!available.has(day))return;
    dialog.close();
    if(day===date.value)return;
    pick(day);
    date.dispatchEvent(new Event('change'));
  };
  dialog.onkeydown=e=>{
    e.stopPropagation();
    const jump={ArrowRight:1,ArrowLeft:-1,ArrowDown:7,ArrowUp:-7}[e.key];
    if(!jump||!e.target.dataset.day)return;
    e.preventDefault();
    const target=new Date(e.target.dataset.day+'T12:00Z');
    target.setUTCDate(target.getUTCDate()+jump);
    const key=target.toISOString().slice(0,10);
    if(!available.has(key))return;
    render(months.indexOf(key.slice(0,7)));
    el('days').querySelector('[data-day="'+key+'"]').focus();
  };
}

function sharedView(params,dates,ids){
  const hour=params.get('hour'), layer=params.get('layer'), day=params.get('date');
  const pins=new Set((params.get('pins')||'').split(',').filter(id=>ids.has(id)));
  return {
    date:dates.includes(day)?day:null,
    hour:hour!==null && /^(?:[0-9]|1[0-9]|2[0-3])$/.test(hour)?hour:'8',
    layer:Object.hasOwn(layers,layer)?layer:'entries',
    station:ids.has(params.get('station'))?params.get('station'):null,
    pins:[...pins].slice(0,3)
  };
}

function startForecast(){
  document.querySelector('main').insertAdjacentHTML('beforebegin',`
    <div id="forecastControls">
      <div class="row"><button id="date" aria-haspopup="dialog"></button>
      <dialog id="calendar" aria-label="Forecast calendar">
        <div class="row"><button id="backMonth" aria-label="Previous month">‹</button>
        <b id="month" aria-live="polite"></b><button id="forwardMonth" aria-label="Next month">›</button></div>
        <div class="week">${'Sun Mon Tue Wed Thu Fri Sat'.split(' ').map(d=>'<small>'+d+'</small>').join('')}</div>
        <div id="days"></div>
        <div class="row"><button id="today">Today</button><button id="tomorrow">Tomorrow</button><button id="closeCalendar">Close</button></div>
      <small>New York time</small>
      </dialog>
      <button id="previous" aria-label="Previous hour">‹</button>
      <select id="hour" aria-label="New York hour"></select>
      <button id="next" aria-label="Next hour">›</button>
      </div>
      <div id="layers"></div>
      <small id="source"><span id="issueDate"></span></small>
    </div>`);
  el('map').insertAdjacentHTML('afterend','<div id="legend"></div>');
  el('search').insertAdjacentHTML('beforebegin','<div id="context" role="status"></div>');
  el('suggestions').after(el('detail'),el('pins'));
  el('map').parentElement.insertAdjacentHTML('beforeend',`
    <div id="timeline">
      <div class="row"><button id="play" disabled>Play</button>
        <select id="speed" aria-label="Playback speed"><option value=".5">0.5×</option><option value="1" selected>1×</option><option value="2">2×</option></select>
        <strong id="chartTitle"></strong><small id="chartKey"></small></div>
      <div id="plot"></div>
    </div>`);
  const viewport=document.createElement('div');
  viewport.id='viewport';
  el('map').before(viewport);
  viewport.append(el('map'),el('legend'));
  el('timeline').insertAdjacentHTML('afterend','<button id="backToMap">↑ Back to map</button>');
  el('backToMap').onclick=()=>el('forecastControls').scrollIntoView();
  const filters=document.createElement('details');
  filters.innerHTML='<summary>Filter by service</summary>';
  el('services').previousElementSibling.replaceWith(filters);
  filters.append(el('services'),el('filter'));
  document.querySelector('header').insertAdjacentHTML('beforeend','<button id="findStation">Find a station</button>');
  el('findStation').onclick=()=>{
    el('search').focus({preventScroll:true});
    el('search').scrollIntoView({block:'start'});
  };
  document.querySelector('header').insertAdjacentHTML('beforeend',`
    <button id="guideButton" aria-haspopup="dialog" aria-label="How to read the forecast">?</button>
    <dialog id="guide" aria-labelledby="guideTitle">
      <form method="dialog" class="row"><strong id="guideTitle">Reading the forecast</strong>
        <button aria-label="Close forecast guide">×</button></form>
      <h2>Expected entries</h2>
      <p>Estimated entries at a station during the selected New York hour. Larger, darker dots mean more entries. Train crowding and available seats aren’t measured.</p>
      <h2>Vs. typical</h2>
      <p>Compares expected entries with the station’s historical reference for that hour. A value of +20% means one fifth more entries than usual. Gray markers indicate unavailable data.</p>
      <h2>Uncertainty</h2>
      <p>The shaded band shows the station’s 90% prediction interval. The map shows its width in entries. Wider ranges mean less precise forecasts. Combined destinations have no shared interval.</p>
      <h2>Compare stations</h2>
      <p>Pin a station, then choose Add a station to compare up to three. Click or drag across the chart to change hours. Full network resets the map and filters while keeping pins.</p>
    </dialog>`);
  el('guideButton').onclick=()=>{pause();el('guide').showModal()};
  el('guide').onkeydown=e=>e.stopPropagation();
  const dates=Object.keys(issue.days).sort(), date=el('date'), hour=el('hour');
  const index=new Map(issue.stations.map((p,i)=>[p.id,i]));
  if(index.size!==points.length||points.some(p=>!index.has(p.id)))throw Error('Station IDs differ');
  const localDate=new Intl.DateTimeFormat('sv-SE',{timeZone:issue.timezone});
  const today=localDate.format(new Date());
  const time=h=>(h%12||12)+(h<12?' AM':' PM');
  const number=x=>Math.round(x).toLocaleString('en-US');
  const pct=x=>x==null?'Unavailable':(x>0?'+':'')+(100*x).toFixed(1)+'%';
  const params=new URLSearchParams(location.search);
  const stations=new Map(items.map(p=>[p.id,p]));
  const view=sharedView(params,dates,stations);
  setupCalendar(date,dates,today,pause,view.date);
  for(let h=0;h<24;h++)hour.add(new Option(time(h),h));
  hour.value=view.hour;
  let rows=null,request=0,layer=view.layer,failed=false;
  if(issue.transport==='json'){
    el('source').insertAdjacentHTML('beforeend',' <a href="../performance/">Forecast performance</a>');
    const credits=el('credits');
    credits.hidden=false;
    const footer=document.createElement('p');
    footer.innerHTML='Independent project using MTA ridership data. Forecasts are estimates. <a href="../visualizations/forecast.html">Open the historical planner</a> · ';
    footer.append(credits);
    el('guide').append(footer);
    const share=document.createElement('button');
    share.id='share';
    share.textContent='Copy link';
    share.title='Share date, hour, layer, selected station and comparison pins';
    el('guideButton').before(share);
    share.onclick=async()=>{
      pause();
      const url=new URL(location.pathname,location.origin);
      url.search=new URLSearchParams({date:date.value,hour:hour.value,layer});
      if(selected)url.searchParams.set('station',selected.id);
      if(pins.size)url.searchParams.set('pins',[...pins].map(p=>p.id).join(','));
      try{
        await navigator.clipboard.writeText(url.href);
        share.textContent='Copied';
        setTimeout(()=>{share.textContent='Copy link'},1800);
      }catch{window.prompt('Copy this forecast link',url.href)}
    };
  }
  const notices=[];
  if(dates.at(-1)<today)notices.push('Forecast period ended '+dates.at(-1)+'. Historical replay only.');
  if(params.has('date')&&!view.date)notices.push('Linked date unavailable. Showing '+date.value+'.');
  if(notices.length){
    const banner=document.createElement('div');
    banner.id='dateNotice';
    banner.setAttribute('role','status');
    banner.textContent=notices.join(' ');
    el('forecastControls').after(banner);
    date.addEventListener('change',()=>{
      if(dates.at(-1)<today)banner.textContent=notices[0];
      else banner.remove();
    },{once:true});
  }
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
    const visible=list.filter(p=>values.get(p.id));
    const {typical,expected}=networkVolume(list.map(p=>p.id),lookup)||{};
    el('context').innerHTML=failed?'Forecast unavailable. <button id="retry">Retry</button>':!rows?'Loading forecast…':
      !visible.length?(list.length?'No forecast for this local hour.':'No matching stations.'):
      `<strong>${number(expected)} expected entries</strong><br>${typical?pct(expected/typical-1)+' vs. typical · ':''}${visible.length} of ${list.length} complexes<br><small>Station entries do not measure train crowding.</small>`;
    if(failed)el('retry').onclick=loadDay;
  }
  function compare(hourOnly=false){
    const panel=el('pins'), plot=el('plot');
    const colors=['#00746e','#b54c14','#6442ac'];
    const relative=layer==='change', current=+hour.value;
    const metric=v=>relative?v?.change:v?.expected;
    const format=v=>metric(v)==null?'Unavailable':relative?pct(v.change):number(v.expected);
    const counts=v=>v?(relative?format(v)+' · ':'')+number(v.expected)+' expected · '+number(v.typical)+' typical':'Unavailable';
    const chart=plot.querySelector('.daily');
    if(pins.size)panel.dataset.hour=time(current);
    if(hourOnly && chart){
      panel.querySelectorAll('[data-pin]').forEach(b=>{
        b.querySelector('small').textContent=counts(values.get(b.dataset.pin));
      });
      chart.querySelector('rect').setAttribute('x',12*current);
      chart.querySelectorAll('circle').forEach(dot=>dot.setAttribute('stroke-width',+dot.dataset.hour===current?9:0));
      chart.querySelectorAll('button').forEach(b=>b.setAttribute('aria-pressed',+b.dataset.hour===current));
      el('cursor').textContent=time(current);
      el('cursor').style.left=(current+.5)/24*100+'%';
      return;
    }
    const networkView=!pins.size&&!selected;
    const active=pins.size?[...pins]:selected?[selected]:[{
      name:matches.length===points.length?'Full network':'Matching stations',ids:matches.map(p=>p.id)
    }];
    const series=active.map((p,i)=>({
      p,color:colors[i],name:esc(networkView?p.name:pinName(p)).replaceAll('"','&quot;'),
      day:Array.from({length:24},(_,h)=>{
        if(!rows)return null;
        const atHour=id=>rows[24*index.get(id)+h];
        return networkView?networkVolume(p.ids,atHour):volume(p,atHour);
      })
    }));
    if(!pins.size && addingPin)setAddingPin(false);
    panel.innerHTML=pins.size?`<h2>Compare stations · ${pins.size} / 3</h2>`+series.map(({p,color,name,day})=>
      `<button class="station" data-pin="${p.id}" style="border-left:4px solid ${color}" aria-label="Unpin ${name}">${name} ×
        <small>${counts(day[current])}</small></button>`).join('')+
      (pins.size<3?'<button id="addStation">'+(addingPin?'Cancel adding station':'+ Add a station')+'</button>':''):'';
    el('chartTitle').innerHTML=series.length>1?'Station comparison':series[0].name;
    const single=series.length===1&&!relative;
    const interval=single&&!active[0].ids;
    el('chartKey').innerHTML=relative?'Change vs. typical · 0% = typical':
      !single?'Expected entries':'<i></i> Forecast <i class="ref"></i> Typical'+
      (interval?' <i class="band"></i> 90% interval':'');
    const samples=series.flatMap(s=>s.day).filter(v=>metric(v)!=null);
    if(!samples.length){
      plot.textContent=failed?'Forecast unavailable':rows?'No supported hours':'Loading forecast…';
      return;
    }
    const peak=Math.max(relative ? .01 : 1,...samples.map(v=>Math.max(Math.abs(metric(v)),single?v.typical:0,interval?v.hi:0)));
    const x=h=>6+h*12, y=v=>relative?52-46*v/peak:98-92*v/peak;
    const curves=series.map(({day,color})=>{
      const path=get=>day.map((v,h)=>metric(v)!=null?
        (metric(day[h-1])!=null?'L':'M')+x(h)+' '+y(get(v)):'').join(' ');
      let under='';
      if(interval){
        // Each adjacent pair is independent so unavailable hours leave gaps.
        day.forEach((v,h)=>{
          const prev=day[h-1];
          if(v&&prev)under+=`<polygon fill="#d4eee8" points="${x(h-1)},${y(prev.lo)} ${x(h)},${y(v.lo)} ${x(h)},${y(v.hi)} ${x(h-1)},${y(prev.hi)}"/>`;
        });
      }
      if(single)under+=`<path d="${path(v=>v.typical)}" stroke="#6c808e" stroke-dasharray="5 4" stroke-width="1.6"/>`;
      return under+`<path d="${path(metric)}" stroke="${color}" stroke-width="2.5"/>`+
        day.map((v,h)=>metric(v)!=null?`<circle data-hour="${h}" cx="${x(h)}" cy="${y(metric(v))}" r=".01" stroke-width="${h===current?9:0}" stroke="${color}"/>`:'').join('');
    });
    const hours=Array.from({length:24},(_,h)=>{
      const hint=time(h)+' ET · '+series.map(s=>s.name+' '+format(s.day[h])).join(' · ');
      return `<button data-hour="${h}" title="${hint}" aria-label="${hint}" aria-pressed="${h===current}"></button>`;
    });
    plot.innerHTML=`<div class="axis"><span>${relative?pct(peak):number(peak)}</span><span>${relative?'0%':number(peak/2)}</span><span>${relative?pct(-peak):'0'}</span></div>
      <div class="daily"><span id="cursor" style="left:${(current+.5)/24*100}%">${time(current)}</span>
      <svg viewBox="0 0 288 104" preserveAspectRatio="none" aria-hidden="true">
      <rect x="${12*current}" width="12" height="104" fill="#e2edf1"/>
      <line x1="0" x2="288" y1="52" y2="52" stroke="${relative?'#556774':'#dce6ea'}" stroke-dasharray="4 3"/>
      ${curves.join('')}</svg>${hours.join('')}</div>
      <div class="ticks"><span>12 AM</span><span>4 AM</span><span>8 AM</span><span>Noon</span><span>4 PM</span><span>8 PM</span></div>`;
  }
  el('pins').addEventListener('click',e=>{
    if(e.target.id==='addStation'){pause();setAddingPin(!addingPin)}
  });
  el('plot').addEventListener('click',e=>{
    if(e.target.dataset.hour!==undefined)selectHour(e.target.dataset.hour);
  });
  el('plot').onpointermove=e=>{
    if(e.buttons!==1 || !e.target.closest('.daily'))return;
    const box=e.target.closest('.daily').getBoundingClientRect();
    const h=Math.max(0,Math.min(23,Math.floor(24*(e.clientX-box.left)/box.width)));
    if(h!==+hour.value)selectHour(h);
  };
  demand={compare,summary,card,context,individual:()=>layer==='width',symbol:p=>marker(values.get(p.id),layer)};
  el('search').addEventListener('focus',pause);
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
  function startPlayback(){
    if(+hour.value===23)selectHour(0);
    play.textContent='Pause';
    timer=setInterval(()=>{
      hour.selectedIndex++;
      if(+hour.value===23)pause();
      draw(true);
    },750/Number(el('speed').value));
  }
  play.onclick=()=>timer===null?startPlayback():pause();
  el('speed').onchange=()=>{if(timer!==null){pause();startPlayback()}};
  document.addEventListener('visibilitychange',()=>{if(document.hidden)pause()});
  const stationPane=map.getPane('stations');
  // Never tween projected positions when the map moves.
  map.on('movestart',()=>stationPane.classList.remove('hour-step'));
  function draw(hourOnly=false){
    stationPane.classList.toggle('hour-step',hourOnly);
    play.disabled=!rows;
    values.clear();
    if(rows)for(const p of items)values.set(p.id,volume(p,lookup));
    if(!hourOnly){
      const spec=layers[layer];
      for(const b of el('layers').children)b.setAttribute('aria-pressed',b.dataset.layer===layer);
      el('legend').innerHTML='<b>'+({entries:'Entries',width:'90% range width',change:'Change from typical'})[layer]+'</b> '+
        spec.labels.map((l,i)=>'<span><i style="background:'+spec.colors[i]+'"></i>'+l+'</span>').join('')+
        '<span><i style="background:#566471;opacity:.38"></i>N/A</span>';
      const replay=date.value<today?'Historical replay · ':'';
      el('issueDate').textContent=replay+'New York time · Issued '+issue.issued.slice(0,10)+' · Data through '+issue.cutoff;
    }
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
    if(hourOnly)compare(true);
    if(selected)detail(selected);
    if(!hourOnly)map.invalidateSize();
  }
  let pending;
  async function readDay(day){
    if(issue.transport==='json'){
      pending=new AbortController();
      const response=await fetch(issue.folder+'/'+day+'.json',{signal:pending.signal});
      if(!response.ok)throw Error('Forecast request failed: '+response.status);
      return response.text();
    }
    // file:// previews cannot fetch sibling files. Only local builds use wrappers.
    const script=document.createElement('script');
    try{
      await new Promise((resolve,reject)=>{
        script.onload=resolve;script.onerror=reject;
        script.src=issue.folder+'/'+day+'.js';document.head.append(script);
      });
      return script.payload;
    }finally{script.remove()}
  }
  async function loadDay(){
    pause();
    const token=++request, day=date.value;
    pending?.abort();
    pending=null;
    document.title='Loading forecast';
    failed=false;rows=cache.get(day);draw();
    if(rows){document.title='NYC Subway Demand · Forecast ready';return;}
    try{
      const raw=await readDay(day);
      if(token!==request)return;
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
    }finally{
      if(token===request)pending=null;
    }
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
  for(const id of view.pins)pins.add(stations.get(id));
  map.invalidateSize();refresh();
  if(view.station)choose(stations.get(view.station));
  loadDay();
}
if(typeof module!=='undefined')module.exports={volume,marker,calendarMonth,networkVolume,sharedView};
else startForecast();
