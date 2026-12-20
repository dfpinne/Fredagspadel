// Minimal relay-server for Padelhallen: kun WebSocket over TLS (wss, port 443 bak vertens proxy).
// Serverer også ../public/index.html fra samme domene, slik at skolenettverket bare ser ett domene.
const http=require('http'),fs=require('fs'),path=require('path');
const {WebSocketServer}=require('ws');
const {Rooms}=require('./relay-core');
const PORT=process.env.PORT||8080,PUB=path.join(__dirname,'..','public');
const MIME={'.html':'text/html; charset=utf-8','.js':'text/javascript','.css':'text/css','.svg':'image/svg+xml','.png':'image/png'};
const server=http.createServer((req,res)=>{
  if(req.url==='/health'){res.writeHead(200);return res.end('ok')}
  let f=req.url.split('?')[0];if(f==='/')f='/index.html';
  const p=path.join(PUB,path.normalize(f).replace(/^(\.\.[\/\\])+/,''));
  fs.readFile(p,(e,d)=>{if(e){res.writeHead(404);return res.end('Ikke funnet')}res.writeHead(200,{'content-type':MIME[path.extname(p)]||'application/octet-stream'});res.end(d)});
});
const wss=new WebSocketServer({server,path:'/ws',maxPayload:256*1024});
const rooms=new Rooms();
wss.on('connection',(ws,req)=>rooms.attach(ws,req.url));
// native ping holder tilkoblingene våkne bak brannmurer og proxyer
setInterval(()=>wss.clients.forEach(ws=>{try{ws.ping()}catch(e){}}),20000);
server.listen(PORT,()=>console.log('Padelhallen-relay på port '+PORT));
