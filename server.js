const http=require('http'),fs=require('fs'),path=require('path');
const PORT=process.env.PORT||3000,KEY=process.env.OWNER_KEY||'',FILE=process.env.DATA_FILE||path.join(__dirname,'data.json');
const ADMIN=['mod','bans','config','codes'];
let docs={};try{docs=JSON.parse(fs.readFileSync(FILE,'utf8'))}catch(e){}
const clients=new Map();let t=null;
const persist=()=>{if(!t)t=setTimeout(()=>{t=null;fs.writeFile(FILE,JSON.stringify(docs),()=>{})},500)};
const send=(c,m)=>c.res.write('data: '+JSON.stringify(m)+'\n\n');
const col=n=>Object.keys(docs).filter(k=>k.startsWith(n+'/')).map(k=>({id:k.slice(n.length+1),data:docs[k]}));
const members=r=>[...clients].filter(([,c])=>c.rooms.has(r));
function peers(r){const m=members(r),list=m.map(([id,c])=>({peer:id,presence:c.rooms.get(r)}));m.forEach(([,c])=>send(c,{k:'peers',room:r,peers:list}))}
function op(b){const c=clients.get(b.p);if(!c)return{err:'offline'};const owner=!!KEY&&b.key===KEY;
 if(b.op==='owner')return{owner};
 if(b.op==='get')return{exists:b.path in docs,data:docs[b.path]};
 if(b.op==='set'||b.op==='delete'){const n=String(b.path).split('/')[0];if(ADMIN.includes(n)&&!owner)return{err:'só o dono'};
  if(b.op==='set')docs[b.path]=b.data;else delete docs[b.path];persist();
  clients.forEach(x=>{if(x.cols.has(n))send(x,{k:'col',col:n,docs:col(n)})});return{}}
 if(b.op==='sub'){c.cols.add(b.col);send(c,{k:'col',col:b.col,docs:col(b.col)});return{}}
 if(b.op==='join'||b.op==='presence'){c.rooms.set(b.room,b.data||{});peers(b.room);return{}}
 if(b.op==='leave'){c.rooms.delete(b.room);peers(b.room);return{}}
 if(b.op==='emit'){members(b.room).forEach(([,x])=>send(x,{k:'msg',room:b.room,topic:b.topic,data:b.data,peer:b.p}));return{}}
 return{err:'op'}}
http.createServer((q,res)=>{const u=new URL(q.url,'http://x');
 if(u.pathname==='/stream'){const id=u.searchParams.get('p');res.writeHead(200,{'Content-Type':'text/event-stream','Cache-Control':'no-cache','X-Accel-Buffering':'no'});
  const c={res,cols:new Set(),rooms:new Map()};clients.set(id,c);send(c,{k:'hello'});
  const hb=setInterval(()=>res.write(':\n\n'),20000);
  q.on('close',()=>{clearInterval(hb);if(clients.get(id)!==c)return;clients.delete(id);c.rooms.forEach((_,r)=>peers(r))});return}
 if(u.pathname==='/op'&&q.method==='POST'){let s='';q.on('data',d=>{s+=d;if(s.length>1e6)q.destroy()});
  q.on('end',()=>{let r;try{r=op(JSON.parse(s))}catch(e){r={err:'pedido inválido'}}res.writeHead(200,{'Content-Type':'application/json'});res.end(JSON.stringify(r))});return}
 const f={'/':'index.html','/index.html':'index.html','/shim.js':'shim.js'}[u.pathname];
 if(!f){res.writeHead(404);return res.end()}
 res.writeHead(200,{'Content-Type':(f.endsWith('js')?'text/javascript':'text/html')+'; charset=utf-8'});fs.createReadStream(path.join(__dirname,f)).pipe(res)
}).listen(PORT,()=>console.log('BlocoVerse na porta '+PORT));
