// Local to this one no-tools Pi call. Never record prompts, image bytes, tokens or headers.
import { appendFileSync } from 'node:fs';
import { createHash } from 'node:crypto';
const log = row => appendFileSync(process.env.ATTENDANCE_WIRE, JSON.stringify(row) + '\n', { mode: 0o600 });
export default function wire(pi) {
  pi.on('before_provider_request', ({ payload }) => {
    const images = (payload.input ?? []).flatMap(item => Array.isArray(item.content) ? item.content : []).filter(part => part.type === 'input_image');
    const hashes = images.map(part => {
      const data = /^data:image\/png;base64,(.+)$/.exec(part.image_url)?.[1];
      return data ? createHash('sha256').update(Buffer.from(data, 'base64')).digest('hex') : null;
    });
    log({ event: 'request', model: payload.model, effort: payload.reasoning?.effort, service_tier: 'default', images: hashes });
    return { ...payload, service_tier: 'default' };
  });
  pi.on('provider_stream_event', ({ data }) => {
    if (data.type !== 'response.completed') return;
    const r = data.response;
    log({ event: 'completed', id: r.id, model: r.model, service_tier: r.service_tier ?? null, input_tokens: r.usage?.input_tokens, output_tokens: r.usage?.output_tokens });
  });
}
