export function driver({op, input, event, state, session, instructions}) {
  if (op==='launch') return {program:'agy',args:['--print','--input-format','stream-json','--output-format','stream-json','--dangerously-skip-permissions',...(session?['--resume',session]:[])],state:{instructions}}
  if (op==='send') return {wire:{type:'user',message:{role:'user',content:[state.instructions,input.handoff,...input.parts.map(p=>p.text || p.content)].filter(Boolean).join('\n')}},state:{delivery:input.delivery_id}}
  const frames=[]
  if (event.type==='assistant') {
    frames.push({type:'message',role:'user',delivery_id:state.delivery})
    frames.push({type:'message',role:'assistant',source_event_id:event.message.id||state.delivery+':answer',parts:event.message.content.filter(p=>p.type==='text')})
  }
  if (event.type==='result') frames.push({type:event.is_error?'error':'done'})
  return {frames}
}
