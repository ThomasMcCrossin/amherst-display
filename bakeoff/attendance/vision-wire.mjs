// Local to this one no-tools Pi call. Never record prompts, image bytes, tokens or headers.
import { appendFileSync } from 'node:fs';
import { createHash } from 'node:crypto';

const log = row => appendFileSync(process.env.ATTENDANCE_WIRE, JSON.stringify(row) + '\n', { mode: 0o600 });

function pngHashes(payload) {
  const parts = [
    ...(payload.input ?? []).flatMap(item => Array.isArray(item.content) ? item.content : []),
    ...(payload.messages ?? []).flatMap(item => Array.isArray(item.content) ? item.content : []),
  ];
  const hashes = [];
  for (const part of parts) {
    let url = null;
    if (part?.type === 'input_image' && typeof part.image_url === 'string') url = part.image_url;
    else if (part?.type === 'image_url' && typeof part.image_url?.url === 'string') url = part.image_url.url;
    if (!url) continue;
    const data = /^data:image\/png;base64,(.+)$/.exec(url)?.[1];
    hashes.push(data ? createHash('sha256').update(Buffer.from(data, 'base64')).digest('hex') : null);
  }
  return hashes;
}

export default function wire(pi) {
  pi.on('before_provider_request', ({ payload }) => {
    const hashes = pngHashes(payload);
    const effort = payload.reasoning?.effort ?? payload.reasoning_effort ?? null;
    const toolCount = Array.isArray(payload.tools) ? payload.tools.length : 0;
    log({
      event: 'request',
      provider: process.env.ATTENDANCE_PROVIDER ?? null,
      model: payload.model,
      effort,
      service_tier: 'default',
      tool_count: toolCount,
      images: hashes,
    });
    return { ...payload, service_tier: 'default' };
  });
  pi.on('provider_stream_event', ({ data }) => {
    if (data.type !== 'response.completed') return;
    const r = data.response;
    log({
      event: 'completed',
      id: r.id,
      model: r.model,
      service_tier: r.service_tier ?? null,
      input_tokens: r.usage?.input_tokens,
      output_tokens: r.usage?.output_tokens,
      reasoning_tokens: r.usage?.output_tokens_details?.reasoning_tokens ?? null,
    });
  });
}
