
const WebSocket=require('ws'),http=require('http');
const {Rooms}=require('./relay-core');const {WebSocketServer}=require('ws');
const srv=http.createServer();const wss=new WebSocketServer({server:srv,path:'/ws'});const rooms=new Rooms();wss.on('connection',(ws,req)=>rooms.attach(ws,req.url));
srv.listen(0,async()=>{
 const port=srv.address().port,url=r=>`ws://localhost:${port}/ws?room=${r}`;
 const cl=(r)=>new Promise(res=>{const ws=new WebSocket(url(r));ws.msgs=[];ws.on('message',d=>ws.msgs.push(JSON.parse(d)));ws.on('open',()=>res(ws))});
 const w=ms=>new Promise(r=>setTimeout(r,ms));
 const h=await cl('ABC12');h.send(JSON.stringify({t:'host'}));await w(100);
 const gs=[];for(let i=0;i<9;i++){const g=await cl('ABC12');g.send(JSON.stringify({t:'join'}));gs.push(g)}await w(200);
 const x=await cl('ABC12');x.send(JSON.stringify({t:'join'}));await w(100);
 console.log('vert ok',h.msgs[0].t,'| gjester slots',gs.map(g=>g.msgs[0].slot).join(','),'| 11. avvist:',x.msgs[0].code);
 h.send(JSON.stringify({t:'m',to:'all',d:{hei:1}}));gs[3].send(JSON.stringify({t:'m',d:{fra:'g3'}}));await w(100);
 console.log('alle fikk melding:',gs.every(g=>g.msgs.some(m=>m.t==='m'&&m.d.hei)),'| vert fikk fra slot 4:',h.msgs.some(m=>m.t==='m'&&m.from===4));
 // gjest 2 mister tilkoblingen og kobler til igjen med token
 const tok=gs[1].msgs[0].token,slot=gs[1].msgs[0].slot;gs[1].terminate();await w(100);
 const back=await cl('ABC12');back.send(JSON.stringify({t:'join',token:tok}));await w(100);
 console.log('reconnect beholder slot:',back.msgs[0].slot===slot,'| vert varslet:',h.msgs.filter(m=>m.t==='peer').map(m=>m.state).slice(-2).join(','));
 // vert faller ut og tar over igjen
 const htok=h.msgs[0].token;h.terminate();await w(100);console.log('gjest varslet hostdown:',gs[0].msgs.some(m=>m.t==='hostdown'));
 const h2=await cl('ABC12');h2.send(JSON.stringify({t:'host',token:htok}));await w(100);console.log('vert tilbake:',h2.msgs[0].t,'| gjester ser hostup:',gs[0].msgs.some(m=>m.t==='hostup'));
 gs[0].send(JSON.stringify({t:'ping'}));await w(50);console.log('pong:',gs[0].msgs.some(m=>m.t==='pong'));
 process.exit(0)});
