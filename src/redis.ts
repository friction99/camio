import Redis from 'ioredis';

export const pub = new Redis();
export const sub = new Redis();

pub.on("error",(err)=>console.error("Redis pub error",err));
sub.on("error",(err)=>console.error("Redis sub error",err));
