// Local to this one no-tools Pi call. Never record prompts, image bytes, tokens or headers.
import { appendFileSync } from 'node:fs';
import { createHash } from 'node:crypto';

const defaultLog = row => appendFileSync(process.env.ATTENDANCE_WIRE, JSON.stringify(row) + '\n', { mode: 0o600 });

export function pngHashes(payload) {
  const parts = [
    ...(payload?.input ?? []).flatMap(item => Array.isArray(item?.content) ? item.content : []),
    ...(payload?.messages ?? []).flatMap(item => Array.isArray(item?.content) ? item.content : []),
  ];
  const hashes = [];
  for (const part of parts) {
    let url = null;
    if (part?.type === 'input_image' && typeof part.image_url === 'string') url = part.image_url;
    else if (part?.type === 'image_url' && typeof part.image_url?.url === 'string') url = part.image_url.url;
    else if (part?.type === 'image_url' && typeof part.image_url === 'string') url = part.image_url;
    if (!url) continue;
    const data = /^data:image\/png;base64,(.+)$/.exec(url)?.[1];
    hashes.push(data ? createHash('sha256').update(Buffer.from(data, 'base64')).digest('hex') : null);
  }
  return hashes;
}

export function registerVisionWire(pi, { log = defaultLog } = {}) {
  pi.on('before_provider_request', ({ payload }, ctx) => {
    const hashes = pngHashes(payload);
    const effort = payload?.reasoning?.effort ?? payload?.reasoning_effort ?? null;
    const toolCount = Array.isArray(payload?.tools) ? payload.tools.length : 0;
    log({
      event: 'request',
      provider: ctx?.model?.provider ?? null,
      model: payload?.model ?? null,
      effort,
      service_tier: 'default',
      tool_count: toolCount,
      images: hashes,
    });
    return { ...payload, service_tier: 'default' };
  });
  pi.on('provider_stream_event', (event, ctx) => {
    const data = event?.data;
    if (!data || typeof data !== 'object' || data.type !== 'response.completed' || !data.response) return;
    const r = data.response;
    log({
      event: 'completed',
      provider: event.provider ?? ctx?.model?.provider ?? null,
      id: r.id ?? null,
      model: r.model ?? null,
      service_tier: r.service_tier ?? null,
      input_tokens: r.usage?.input_tokens,
      output_tokens: r.usage?.output_tokens,
      reasoning_tokens: r.usage?.output_tokens_details?.reasoning_tokens ?? null,
    });
  });
}

export default function wire(pi) {
  registerVisionWire(pi);
}
