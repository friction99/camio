import express from "express";
const app = express();
import {Request,Response} from "express";
import http from "http";
import {initWebSocket} from "./websocketServer";
import {initRedisSubscription} from "./websocketServer";

const PORT = process.env.PORT || 3000;


app.get("/health",(req:Request,res:Response):Response =>{
    return res.json({message:"Hello from express"});
})

async function bootstrap(){
    const server = http.createServer(app);
    await initRedisSubscription();
    initWebSocket(server);
    server.listen(PORT,()=>{
        console.log("Server started on port: " + PORT);
    });
}

bootstrap().catch(err=>{
    console.log(err);
    process.exit(1);
})
