(({io,detach,branchId,directoryId,taskId,log})=>{
 const call=(op,args,data)=>io(op,JSON.stringify(args),data,undefined);
 const enc=value=>typeof value==='string'?new TextEncoder().encode(value):value;
 const fs={
  async read(uri,opts={}){const v=await call('read',{...opts,uri});return v instanceof Uint8Array&&opts.encoding!=='bytes'?new TextDecoder().decode(v):v},
  async write(uri,data,opts={}){return call('write',{...opts,uri},enc(data))},
  async list(uri='/',opts={}){return call('list',{...opts,uri})},
  async stat(uri){return call('stat',{uri})},
  async mkdir(uri){return call('mkdir',{uri})},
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
 const cluster={node(target){if(target!=='local')throw Error('Only local node is available');
 return {proc:{async exec(options,args=[]){return call('exec',typeof options==='string'?{program:options,args}:options)}},
 http:{async fetch(url,{body,...options}={}){const r=await call('http',{...options,url},enc(body));r.text=async()=>new TextDecoder().decode(r.body);r.json=async()=>JSON.parse(await r.text());return r}}}}};
 const branch={uri:'mygo://'+branchId,space:directoryId,canvas:directoryId.replace(/\/$/,'')+'/.mygo/default.canvas'};
 const task={id:taskId,async detach(value){return detach(value)}};
 for(const [name,value] of Object.entries({fs,entry,branch,cluster,task}))Object.defineProperty(globalThis,name,{value:Object.freeze(value)});
 globalThis.sleep=async ms=>call('sleep',{ms});
 globalThis.console={log(...args){log(args.join(' '))}};
})
