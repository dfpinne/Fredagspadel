// Delt rom-logikk for Node-serveren. Samme protokoll som cloudflare/worker.js.
// Protokoll (JSON-tekst over WebSocket):
//  klient -> server:  {t:'host',room,token?}  {t:'join',room,token?}  {t:'m',to,d}  {t:'ping'}
//  server -> klient:  {t:'ok',role,slot,room,token}  {t:'err',code,msg}  {t:'peer',slot,state}
//                     {t:'m',from,d}  {t:'pong'}  {t:'hostdown'}  {t:'hostup'}  {t:'closed'}
const MAX=10, GRACE=90000, IDLE=45000;
const rnd=()=>Math.random().toString(36).slice(2,12);
class Rooms{
  constructor(){this.rooms=new Map();setInterval(()=>this.sweep(),5000)}
  send(ws,o){try{if(ws&&ws.readyState===1)ws.send(JSON.stringify(o))}catch(e){}}
  attach(ws,url){
    const room=(new URL(url,'http://x').searchParams.get('room')||'').toUpperCase().slice(0,8);
    ws.ctx={room,slot:-1,last:Date.now()};
    ws.on('message',buf=>{
      let m;try{m=JSON.parse(buf.toString())}catch(e){return}
      ws.ctx.last=Date.now();
      if(m.t==='ping')return this.send(ws,{t:'pong'});
      if(m.t==='host')return this.host(ws,room,m);
      if(m.t==='join')return this.join(ws,room,m);
      if(m.t==='m')return this.relay(ws,m);
    });
    ws.on('close',()=>this.drop(ws));
    ws.on('error',()=>{});
  }
  host(ws,room,m){
    if(!/^[A-Z0-9]{3,8}$/.test(room))return this.send(ws,{t:'err',code:'badroom',msg:'Ugyldig romkode'});
    let r=this.rooms.get(room);
    if(r&&m.token&&r.hostToken===m.token){ // vert kobler til igjen
      if(r.host&&r.host!==ws)try{r.host.close()}catch(e){}
      r.host=ws;r.hostGone=0;ws.ctx.slot=0;
      this.send(ws,{t:'ok',role:'host',slot:0,room,token:r.hostToken,peers:[...r.guests.keys()]});
      r.guests.forEach(g=>this.send(g.ws,{t:'hostup'}));return;
    }
    if(r&&(r.host||r.hostGone))return this.send(ws,{t:'err',code:'taken',msg:'Romkoden er allerede i bruk'});
    r={host:ws,hostToken:rnd(),guests:new Map(),hostGone:0};this.rooms.set(room,r);ws.ctx.slot=0;
    this.send(ws,{t:'ok',role:'host',slot:0,room,token:r.hostToken,peers:[]});
  }
  join(ws,room,m){
    const r=this.rooms.get(room);
    if(!r||(!r.host&&!r.hostGone))return this.send(ws,{t:'err',code:'noroom',msg:'Fant ikke rommet'});
    // gjest kobler til igjen med token
    for(const [slot,g] of r.guests){if(m.token&&g.token===m.token){
      if(g.ws&&g.ws!==ws)try{g.ws.close()}catch(e){}
      g.ws=ws;g.gone=0;ws.ctx.slot=slot;
      this.send(ws,{t:'ok',role:'guest',slot,room,token:g.token});
      if(r.host)this.send(r.host,{t:'peer',slot,state:'back'});return}}
    if(r.guests.size+1>=MAX)return this.send(ws,{t:'err',code:'full',msg:'Rommet er fullt (maks 10)'});
    let slot=1;while(r.guests.has(slot))slot++;
    const token=rnd();r.guests.set(slot,{ws,token,gone:0});ws.ctx.slot=slot;
    this.send(ws,{t:'ok',role:'guest',slot,room,token});
    if(r.host)this.send(r.host,{t:'peer',slot,state:'join'});
    if(!r.host)this.send(ws,{t:'hostdown'});
  }
  relay(ws,m){
    const r=this.rooms.get(ws.ctx.room);if(!r)return;
    const from=ws.ctx.slot;
    if(from===0){ // vert -> alle eller én
      if(m.to==='all')r.guests.forEach(g=>this.send(g.ws,{t:'m',from:0,d:m.d}));
      else{const g=r.guests.get(m.to);if(g)this.send(g.ws,{t:'m',from:0,d:m.d})}
    }else if(from>0&&r.host)this.send(r.host,{t:'m',from,d:m.d}); // gjester snakker bare med verten
  }
  drop(ws){
    const r=this.rooms.get(ws.ctx.room);if(!r)return;
    if(ws.ctx.slot===0&&r.host===ws){r.host=null;r.hostGone=Date.now();r.guests.forEach(g=>this.send(g.ws,{t:'hostdown'}))}
    else if(ws.ctx.slot>0){const g=r.guests.get(ws.ctx.slot);if(g&&g.ws===ws){g.ws=null;g.gone=Date.now();if(r.host)this.send(r.host,{t:'peer',slot:ws.ctx.slot,state:'drop'})}}
  }
  sweep(){
    const now=Date.now();
    this.rooms.forEach((r,code)=>{
      r.guests.forEach((g,slot)=>{
        if(g.gone&&now-g.gone>GRACE){r.guests.delete(slot);if(r.host)this.send(r.host,{t:'peer',slot,state:'leave'})}
        else if(g.ws&&now-g.ws.ctx.last>IDLE){try{g.ws.close()}catch(e){}}
      });
      if(r.host&&now-r.host.ctx.last>IDLE){try{r.host.close()}catch(e){}}
      if(!r.host&&r.hostGone&&now-r.hostGone>GRACE){r.guests.forEach(g=>{this.send(g.ws,{t:'closed'});try{g.ws&&g.ws.close()}catch(e){}});this.rooms.delete(code)}
    });
  }
}
module.exports={Rooms};
