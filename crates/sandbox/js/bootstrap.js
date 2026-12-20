(({backend,io,detach,branchId,directoryId,canvasUri,taskId,log})=>{
 const call=(op,args,data)=>io(op,JSON.stringify(args),data,undefined);
 const enc=value=>typeof value==='string'?new TextEncoder().encode(value):value;
 const fs={
  async read(uri,opts={}){const v=await call('read',{...opts,uri});return v instanceof Uint8Array&&opts.encoding!=='bytes'?new TextDecoder().decode(v):v},
  async write(uri,data,opts={}){return call('write',{...opts,uri},enc(data))},
  async list(uri='/',opts={}){return call('list',{...opts,uri})},
  async stat(uri){return call('stat',{uri})},
  async mkdir(uri,{type,meta}={}){return call('mkdir',{uri,type,meta})},
  async rm(uri,opts={}){return call('rm',{...opts,uri})},
  async mv(uri,to,opts={}){return call('mv',{...opts,uri,to})},
  async cp(uri,to,opts={}){return call('cp',{...opts,uri,to})},
  async glob(uri,pattern){if(pattern===undefined){const i=uri.lastIndexOf('/');pattern=uri.slice(i+1);uri=i<0?'.':uri.slice(0,i)||'/'}return call('glob',{uri,pattern})}
 };
 const entry={
  async context(uri){return call('context',{uri})},
  async actions(uri){return call('actions',{uri})},
  async call(uri,action,args={}){return call('call',{uri,action,args})}
 };
 const cluster={node(target){if(typeof target!=='string'||!target)throw Error('Missing target');
 return {async channel(service){const id=await call('channel',{target,service});return {read:()=>call('channel.read',{id}),write:bytes=>call('channel.write',{id},enc(bytes)),close:()=>call('channel.close',{id})}},mcp:{tools:server=>call('mcp',{target,server,method:'tools/list'}),call:(server,name,args={})=>call('mcp',{target,server,method:'tools/call',name,arguments:args})},proc:{async exec(options,args=[]){return call('exec',{...(typeof options==='string'?{program:options,args}:options),target})}},
 http:{async fetch(url,{body,...options}={}){const r=await call('http',{...options,url,target},enc(body));r.text=async()=>new TextDecoder().decode(r.body);r.json=async()=>JSON.parse(await r.text());return r}}}}};
 if(backend){
   const {item,args,annotation}=backend;
   const ctx={fs,entry:{...entry,uri:item.uri,meta:item.meta},annotation};
   if(args)ctx.cluster=cluster;
   else{for(const k of ['write','mkdir','rm','mv','cp'])delete fs[k];delete ctx.entry.call}
   globalThis.invokeBackend=async (ready,mod)=>{
     await ready;
     const result=args?await mod.call(item,args.action,args,ctx):await mod.to_context(item,ctx);
     if(args)return JSON.stringify(result);
     return JSON.stringify(result,(_,value)=>{
       if(!(value instanceof Uint8Array))return value;
       let raw='';
       for(let i=0;i<value.length;i+=4096)raw+=String.fromCharCode(...value.subarray(i,i+4096));
       return btoa(raw);
     });
   };
   return;
 }
 const branch={uri:'mygo://'+branchId,space:directoryId,canvas:canvasUri};
 const task={id:taskId,async detach(value){return detach(value)}};
 for(const [name,value] of Object.entries({fs,entry,branch,cluster,task}))Object.defineProperty(globalThis,name,{value:Object.freeze(value)});
 globalThis.sleep=async ms=>call('sleep',{ms});
 globalThis.console={log(...args){log(args.join(' '))}};
})
