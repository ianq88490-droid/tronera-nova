const {WebSocketServer}=require('ws'),fs=require('fs'),DBF='db.json';
const db=fs.existsSync(DBF)?JSON.parse(fs.readFileSync(DBF)):{};
const save=()=>fs.writeFileSync(DBF,JSON.stringify(db));
const rooms={};let wss=new WebSocketServer({port:process.env.PORT||8080});
const peers=r=>Object.values(rooms[r]||{}).map(c=>({by:c.uid,presence:c.pres||{}}));
const bc=(r,m)=>Object.values(rooms[r]||{}).forEach(c=>c.ws.send(JSON.stringify(m)));
wss.on('connection',ws=>{let me={ws,uid:null,room:null};
 const leave=()=>{if(me.room&&rooms[me.room]){delete rooms[me.room][me.uid];bc(me.room,{t:'peers',p:peers(me.room)});me.room=null}};
 ws.on('message',d=>{let m;try{m=JSON.parse(d)}catch(e){return}if(!m.u||String(m.u).length>30)return;me.uid=m.u;const a=m.a||{},rep=v=>ws.send(JSON.stringify({r:m.r,v}));
  if(m.op=='get')rep(db[a.path]||null);
  else if(m.op=='set'){const v=a.data||{};db[a.path]={pts:Math.max(0,+v.pts||0),nm:String(v.nm||'').slice(0,14),w:+v.w||0,l:+v.l||0};save();rep(1)}
  else if(m.op=='top')rep(Object.entries(db).filter(([k])=>k.startsWith('ranks/')).map(([k,v])=>({id:k.slice(6),...v})).sort((x,y)=>y.pts-x.pts).slice(0,a.n||10));
  else if(m.op=='join'){leave();me.room=String(a.room).slice(0,20);(rooms[me.room]=rooms[me.room]||{})[me.uid]=me;rep(1);bc(me.room,{t:'peers',p:peers(me.room)})}
  else if(m.op=='pres'&&me.room){me.pres=a.p;bc(me.room,{t:'peers',p:peers(me.room)})}
  else if(m.op=='emit'&&me.room)bc(me.room,{t:'msg',type:a.type,by:me.uid,data:a.data});
  else if(m.op=='leave')leave()});
 ws.on('close',leave)});
console.log('Billar 3D servidor en puerto',process.env.PORT||8080);
