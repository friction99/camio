import {WebSocketServer,WebSocket} from "ws";
import type {Server} from "http";
import {pub,sub} from "./redis";

const rooms: Map<string,Set<WebSocket>> = new Map();
const clientInfo : Map<WebSocket,{roomId:string,userId:string,displayName:string,message?:string}> = new Map();

export async function initRedisSubscription(){
    await sub.psubscribe("room:*");
    console.log("Redis pub connected");
}

sub.on("pmessage",async(_pattern,channel,raw)=>{
    let parsed;
    try {
        parsed = JSON.parse(raw);
    } catch (err) {
        console.error("invalid redis message JSON", raw);
        return;
    }

    const { roomId,payload } = parsed;
    if (!roomId) return;
    const data = JSON.parse(payload);
    // Always read latest members from Redis
    const redisMembers = await pub.smembers(`room:${roomId}:members`);
    const parsedMembers = redisMembers.map(m => {
        const [userId, displayName] = m.split(":");
        return { userId, displayName };
    });
    let msg;
    if(data.type==='chat'){
        msg = JSON.stringify({
            type:data.type,
            roomId,
            message:data.message,
            sendBy:data.displayName,
            timestamp:data.timestamp,
        })
    }
    else msg = JSON.stringify({
        type: data.type,
        roomId,
        parsedMembers
    });

    //redis-broadcast
    rooms.get(roomId)?.forEach((client)=>{
        if(client.readyState === WebSocket.OPEN){
            client.send(msg);
        }
    })
})
async function broadcastPresence(roomId:string){
    const redisMembers = await pub.smembers(`room:${roomId}:members`);
    const parsedMembers = redisMembers.map((m)=>{
        const [userId,displayName] = m.split(":");
        return {userId,displayName};
    })
    const payload = JSON.stringify({
        type:"presence",
        roomId,
        parsedMembers,
    });

    rooms.get(roomId)?.forEach((client)=>{
        if(client.readyState === WebSocket.OPEN){
            client.send(payload);
        }
    })

    await pub.publish(`room:${roomId}`, JSON.stringify({ roomId, payload }));
}
export function initWebSocket(server:Server){
    const wss = new WebSocketServer({server});
    wss.on('connection', (ws)=>{
        console.log("Client connected");
        ws.send("Hello from websocket server");
        ws.on("message",async (message)=>{
          let data;
          try{
              data = JSON.parse(message.toString());
          }catch(e){
              console.log("Invalid JSON",message.toString());
              return;
          }
          if(data.type === "join") {
              const {roomId, userId, displayName} = data;
              clientInfo.set(ws, {roomId, userId, displayName});
              if (!rooms.has(roomId)) {
                    rooms.set(roomId,new Set());
              }
              rooms.get(roomId)!.add(ws);
              await pub.sadd(`room:${roomId}:members`, `${userId}:${displayName}`);
              //publis join to redis
              await broadcastPresence(roomId)
          }
          if(data.type === "chat"){
              const {message,roomId,userId} = data;
              const info = clientInfo.get(ws);
              if(!info || info.roomId!==roomId){
                  console.log("Chat ignored:client not in this room");
                  return;
              }
              const payload = JSON.stringify({
                  type:"chat",
                  roomId,
                  userId,
                  message,
                  displayName:info.displayName,
                  timestamp:Date.now()
              })
              //publish to redis

              await pub.publish(`room:${roomId}`,JSON.stringify({roomId,payload}));
          }
        });
        ws.on("close",async()=>{
            const info = clientInfo.get(ws);
            if(info){
                const {roomId,userId,displayName} = info;
                rooms.get(roomId)?.delete(ws);
                clientInfo.delete(ws);
                console.log(`${displayName} has left the chat`);
                await pub.srem(`room:${roomId}:members`, `${userId}:${displayName}`);
                await broadcastPresence(roomId);
            }
        })
    })
}