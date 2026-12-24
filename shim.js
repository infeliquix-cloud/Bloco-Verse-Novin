(()=>{
const rnd=()=>Math.random().toString(36).slice(2,12),ls=k=>{try{return localStorage.getItem(k)}catch(e){return null}};
const ME=rnd(),cols={},rooms={};let ready,es;const open=new Promise(r=>ready=r);
let UID=ls('bv_uid');if(!UID){UID='u'+rnd();try{localStorage.setItem('bv_uid',UID)}catch(e){}}
const call=async o=>{await open;const r=await fetch('/op',{method:'POST',body:JSON.stringify(Object.assign({p:ME,key:ls('bv_owner')},o))});const j=await r.json();if(j.err)throw new Error(j.err);return j};
const quiet=o=>call(o).catch(()=>{});
const snap=d=>({docs:d.map(x=>({id:x.id,exists:true,data:()=>x.data}))});
es=new EventSource('/stream?p='+ME);
es.onmessage=e=>{const m=JSON.parse(e.data);
 if(m.k==='hello'){ready();Object.keys(cols).forEach(c=>quiet({op:'sub',col:c}));Object.values(rooms).forEach(r=>quiet({op:'join',room:r.name,data:r.me}))}
 if(m.k==='col'&&cols[m.col]){cols[m.col].last=snap(m.docs);cols[m.col].fns.forEach(f=>f(cols[m.col].last))}
 const r=rooms[m.room];if(!r)return;
 if(m.k==='peers'){r.last={peers:m.peers.map(p=>Object.assign({isMe:p.peer===ME},p))};r.pf.forEach(f=>f(r.last))}
 if(m.k==='msg')(r.ev[m.topic]||[]).forEach(f=>f({data:m.data,peer:m.peer,isMe:m.peer===ME}))};
function room(name){if(rooms[name])return rooms[name].api;
 const r=rooms[name]={name,me:{},pf:[],ev:{},last:null};let busy=false,dirty=false;
 const push=async()=>{dirty=true;if(busy)return;busy=true;while(dirty&&rooms[name]===r){dirty=false;await quiet({op:'presence',room:name,data:r.me})}busy=false};
 r.api={onPeers:f=>{r.pf.push(f);if(r.last)f(r.last)},on:(t,f)=>(r.ev[t]=r.ev[t]||[]).push(f),
  emit:(t,d)=>quiet({op:'emit',room:name,topic:t,data:d}),presence:p=>{Object.assign(r.me,p);push()},
  leave:()=>{if(name&&rooms[name]===r){delete rooms[name];quiet({op:'leave',room:name})}},join:async n=>{const a=room(n);await call({op:'join',room:n,data:rooms[n].me});return a}};
 quiet({op:'join',room:name,data:r.me});return r.api}
const db={doc:path=>({get:async()=>{const j=await call({op:'get',path});return{exists:j.exists,data:()=>j.data}},set:data=>call({op:'set',path,data}),delete:()=>call({op:'delete',path})}),
 collection:n=>({onSnapshot:f=>{const c=cols[n]=cols[n]||{fns:[],last:null};c.fns.push(f);if(c.last)f(c.last);else quiet({op:'sub',col:n})}})};
const user={id:async()=>UID,isOwner:async()=>(await call({op:'owner'})).owner};
window.__adopt=true;
window.claude={use:async n=>{await open;return n==='db'?db:n==='user'?user:n==='room'?room(''):null}};
})();
