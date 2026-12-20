import {render} from 'preact'
import {useEffect,useState,useRef} from 'preact/hooks'

type Entry={entryId:string,name:string,kind:string,extType?:string}
type Model={id:string,modelKey:string}
type Message={id:string,kind:string,body:{parts:{text?:string,type:string,uri?:string,name?:string}[]}}
let bearer=''
const headers=()=>({Authorization:'Bearer '+bearer,'Idempotency-Key':crypto.randomUUID(),'Content-Type':'application/json'})
async function api(path:string,data?:object,method=data?'POST':'GET'){
 const response=await fetch('/v1/'+path,{method,headers:headers(),body:JSON.stringify(data)})
 if(!response.ok)throw Error(response.status===409?'内容已变更，请重新打开':response.status===403?'访问令牌无效':'请求失败 · '+response.status)
 return response.json()
}
const query=(uri:string)=>'?uri='+encodeURIComponent(uri)
function App(){
 const [ready,connect]=useState(false),[error,warn]=useState(''),[models,setModels]=useState<Model[]>([]),[current,open]=useState<Entry>(),[folder,select]=useState('/'),[version,refresh]=useState(0)
 const run=(fn:()=>Promise<void>)=>{warn('');fn().catch(e=>warn(e.message))}
 async function load(){setModels(await api('models'));connect(true)}
 if(!ready)return <form class="login" onSubmit={e=>{e.preventDefault();bearer=String(new FormData(e.currentTarget).get('token'));run(load)}}>
 <strong>MyGo</strong><h2>连接本机空间</h2><label>本次运行的访问令牌<input name="token" type="password" autoComplete="off" required/></label><button class="primary">连接</button><output>{error}</output></form>
 async function create(kind:string){
 const name=prompt(kind==='dir'?'目录名':kind==='stream'?'分支名':'文档名')
 if(!name||name.includes('/'))return
 const base=folder==='/'?'':folder
 const space=base.replace(/\/\.mygo(?:\/branch)?$/,'')
 const uri=kind==='stream'?space+'/.mygo/branch/'+name+(name.endsWith('.branch')?'':'.branch'):base+'/'+name+(kind==='file'&&!name.endsWith('.md')?'.md':'')
 const data=kind==='dir'?await api('fs/mkdir',{uri}):await api('fs',{uri,baseRevision:null,kind,...(kind==='stream'?{extType:'mygo/branch',config:models.length?{modelId:models[0].id}:null}:{text:''})},'PUT')
 refresh(n=>n+1);if(kind!=='dir')open(await api('entries/'+data.entryId))
 }
 return <><aside><strong>MyGo</strong><div class="row"><button onClick={()=>run(()=>create('dir'))}>＋目录</button><button onClick={()=>run(()=>create('file'))}>＋文档</button><button onClick={()=>run(()=>create('stream'))}>＋对话</button></div>
 <nav><button onClick={()=>select('/')}>空间根目录</button><Tree {...{path:'/',version,open,select,current,warn}}/></nav>
 <small>新建位置 · {folder}</small><button onClick={()=>open(undefined)}>模型设置</button></aside>
 <main><header>{current?.name||'模型设置'}</header>{error&&<output role="alert">{error}</output>}
 {current?current.kind==='file'?<Editor key={current.entryId} entry={current} run={run}/>:<Chat key={current.entryId} entry={current} models={models} run={run} warn={warn}/>:<form class="settings" onSubmit={e=>{e.preventDefault();const form=e.currentTarget;const d=Object.fromEntries(new FormData(form));run(async()=>{
 const {id:providerId}=await api('providers',{name:d.name,baseUrl:d.url,protocol:'anthropic-messages'})
 if(d.secret)await api('secrets',{providerId,value:d.secret},'PUT')
 await api('models',{providerId,modelKey:d.model});form.reset();await load()
 })}}>
 <h2>Anthropic Messages</h2>{models.map(m=><p key={m.id}>{m.modelKey}</p>)}
 <label>供应商<input name="name" required/></label><label>服务地址<input name="url" type="url" placeholder="https://api.anthropic.com" required/></label><label>模型名称<input name="model" required/></label><label>本机密钥<input type="password" name="secret" autoComplete="off"/></label><button class="primary">添加模型</button></form>}</main></>
}
type TreeProps={path:string,version:number,open:(e:Entry)=>void,select:(p:string)=>void,current?:Entry,warn:(s:string)=>void}
function Tree(props:TreeProps){
 const {path,version,current}=props
 const [list,set]=useState<Entry[]>([]),[expanded,toggle]=useState<string[]>([])
 useEffect(()=>{let live=true;api('fs/list'+query(path)).then(v=>live&&set(v)).catch(e=>props.warn(e.message));return()=>{live=false}},[path,version])
 return <div class="tree">{list.map(e=>{
 const uri=(path==='/'?'':path)+'/'+e.name,dir=e.kind==='dir',show=expanded.includes(uri)
 return <div key={e.entryId}><button aria-current={current?.entryId===e.entryId} disabled={!dir&&e.extType!=='mygo/branch'&&!e.name.endsWith('.md')} onClick={()=>{if(!dir){props.open(e);return}props.select(uri);toggle(show?expanded.filter(x=>x!==uri):[...expanded,uri])}}>{dir?show?'⌄ ':'› ':e.kind==='file'?'# ':'◎ '}{e.name}</button>
 {dir&&show&&<Tree {...props} path={uri}/>}</div>
 })}</div>
}
type Pane={entry:Entry,run:(f:()=>Promise<void>)=>void}
function Editor({entry,run}:Pane){
 const [text,edit]=useState(''),[base,save]=useState(''),[dirty,change]=useState(false)
 const uri='mygo://'+entry.entryId
 useEffect(()=>run(async()=>{const doc=await api('fs'+query(uri));if(typeof doc.text!=='string')throw Error('无法作为纯文本打开');edit(doc.text);save(doc.revision)}),[uri])
 return <><textarea aria-label="Markdown 正文" disabled={!base} value={text} onInput={e=>{edit(e.currentTarget.value);change(true)}}/><button class="primary" disabled={!dirty} onClick={()=>run(async()=>{const r=await api('fs',{uri,text,baseRevision:base},'PUT');save(r.revision);change(false)})}>保存文档</button></>
}
function Chat({entry,models,run,warn}:Pane&{models:Model[],warn:(msg:string)=>void}){
 const [history,set]=useState<Message[]>([]),[draft,stream]=useState(''),[text,edit]=useState(''),[model,choose]=useState(''),[sending,lock]=useState(false),[pending,count]=useState(0)
 const id=entry.entryId,path='branches/'+id+'/',timeline=useRef<HTMLDivElement>(null)
 const call=(action:string,args={})=>api('entries/'+id+'/call',{action,...args})
 useEffect(()=>{
 const controller=new AbortController(),{signal}=controller
 let seq=0
 async function reload(){const n=++seq;const [rows,inbox,info]=await Promise.all([api(path+'records'),api(path+'inbox'),api('entries/'+id)]);if(!signal.aborted&&n===seq){set(rows);count(inbox.length);choose(info.meta.config?.modelId||'')}}
 async function listen(){
 while(!signal.aborted){try{
 const s=await fetch('/v1/'+path+'events',{headers:headers(),signal})
 if(!s.ok||!s.body)throw Error('实时连接失败')
 const reader=s.body.pipeThrough(new TextDecoderStream()).getReader()
 stream('');await reload();let rest=''
 while(!signal.aborted){const {done,value}=await reader.read();if(done)break;rest+=value;const events=rest.split('\n\n');rest=events.pop()!
 for(const event of events){const [name,line]=event.split('\n');if(!line)continue;const data=JSON.parse(line.slice(6))
 if(name==='event: message.delta'&&data.field==='text')stream(t=>t+data.delta)
 if(name==='event: stream.snapshot')stream(data.items.map((i:{text:string})=>i.text).join(''))
 if(name==='event: stream.clear'||name==='event: resync')stream('')
 if(name==='event: branch.idle'&&data.error)warn('运行中断，请检查模型设置后继续')
 if(name.startsWith('event: branch.')||name==='event: resync')void reload().catch(e=>warn(e.message))
 }}
 }catch{if(signal.aborted)return;warn('正在重新连接…')}await new Promise(r=>setTimeout(r,1200))
 }}
 void listen();return()=>controller.abort()
 },[id])
 useEffect(()=>{const el=timeline.current;if(el)el.scrollTop=el.scrollHeight},[history,draft])
 async function send(){lock(true);try{
 const parts=text.split(/(@[^\s]+)/g).filter(Boolean).map(t=>t.startsWith('@')&&t.length>1?{type:'ref',uri:t.slice(1)}:{type:'text',text:t})
 await call('enqueue',{payload:{parts}});edit('')
 try{await call('start')}catch{warn('已收件，尚未启动。请点继续。')}
 }finally{lock(false)}}
 return <><div class="row"><select aria-label="模型" value={model} onChange={e=>{const modelId=e.currentTarget.value;run(async()=>{await call('configure',{value:{modelId}});choose(modelId)})}}><option value="" disabled>选择模型</option>{models.map(m=><option value={m.id}>{m.modelKey}</option>)}</select>
 {(['start','pause','stop'] as const).map(a=><button onClick={()=>run(()=>call(a))}>{{start:'继续',pause:'暂停',stop:'停止'}[a]}</button>)}</div>
 <section ref={timeline}>{!history.length&&<h2>从一条消息开始</h2>}{history.map(r=><article key={r.id}><small>{{user:'你',assistant:'MyGo',tool:'工具'}[r.kind]}</small>{r.body.parts.map(p=>p.type==='thinking'?null:<div>{p.text||p.name||(p.uri?'@'+p.uri:'')}</div>)}</article>)}{draft&&<article id="draft"><small>MyGo · 生成中</small>{draft}</article>}</section>
 <form onSubmit={e=>{e.preventDefault();run(send)}}><textarea aria-label="消息" placeholder="输入消息，@/文档.md 引用文件" disabled={sending} value={text} onInput={e=>edit(e.currentTarget.value)}/><div class="row"><small>{pending?'待处理 '+pending+' 条':'引用在发送时锁定'}</small><button class="primary" disabled={!model||!text.trim()||sending}>发送</button></div></form></>
}
render(<App/>,document.querySelector('#app')!)
