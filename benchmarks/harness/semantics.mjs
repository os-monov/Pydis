// Normalize representation only: keep order, role, reasoning, call IDs, arguments and results.
export function items(messages) {
  return messages.flatMap(message => message.content.map(block => {
    if (block.type === 'text') return message.role === 'tool'
      ? ['result', message.toolCallId, block.text] : ['text', message.role, block.text];
    if (block.type === 'reasoning') return ['reasoning', block.text];
    if (block.type === 'tool-call') return ['call', block.id, block.name, block.arguments];
    throw Error(`Unsupported block: ${block.type}`);
  }));
}

export function signature(c) {
  switch(c.type) {
    case 'block-start': return ['start', c.index, c.blockType];
    case 'block-end': return ['end', c.index, ...items([{role:'assistant', content:[c.block]}])[0]];
    case 'text-delta': case 'reasoning-delta': return [c.type, c.index, c.text];
    case 'tool-call-delta': return [c.type, c.index, c.id, c.name, c.argumentsDelta];
    case 'usage': return ['usage', c.usage.inputTokens, c.usage.outputTokens];
    case 'finish': return ['finish', c.reason.kind];
    default: throw Error(`Unsupported chunk: ${c.type}`);
  }
}
