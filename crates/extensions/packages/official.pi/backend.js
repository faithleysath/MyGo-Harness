export function driver({op, event, input, state, session, instructions, cwd}) {
  if (op === 'launch') {
    const path = session || cwd + '/session-' + Date.now() + '.jsonl'
    return {program:'pi', args:['--mode','rpc','--session',path,'--append-system-prompt',instructions], state:{path}}
  }
  if (op === 'send') {
    if (input.type === 'cancel') return {wire:{type:'abort'}}
    const message = [input.handoff, ...input.parts.map(p=>p.text || p.content)].filter(Boolean).join('\n')
    return {wire:{type:'prompt',message,id:input.delivery_id}, state:{...state,delivery:input.delivery_id}}
  }
  const frames = []
  if (event.type === 'response' && !event.success) frames.push({type:'error'})
  if (event.type === 'message_end') {
    const m = event.message
    if (m.role === 'user') frames.push({type:'message',role:'user',delivery_id:state.delivery},{type:'session_ref',native_session_ref:state.path})
    if (m.role === 'assistant') {
      const parts = m.content.flatMap(p=>p.type==='text'?[{type:'text',text:p.text}]:p.type==='toolCall'?[{type:'tool_call',callId:p.id,name:p.name,input:p.arguments}]:[])
      if (parts.length) frames.push({type:'message',role:'assistant',parts,source_event_id:state.delivery+':'+m.timestamp})
      if (['error','aborted'].includes(m.stopReason)) frames.push({type:'error'})
    }
    if (m.role === 'toolResult') frames.push({type:'tool_result',callId:m.toolCallId,text:m.content.map(p=>p.text).join('\n'),source_event_id:state.delivery+':'+m.toolCallId})
  }
  if (event.type==='message_update' && event.assistantMessageEvent?.type==='text_delta') frames.push({type:'delta',text:event.assistantMessageEvent.delta})
  if (event.type==='agent_end') frames.push({type:'done'})
  return {frames}
}
