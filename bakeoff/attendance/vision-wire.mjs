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
  // Gemini SDK payloads (opencode-go/gemini-4-argon) carry inlineData parts in contents.
  for (const item of payload?.contents ?? []) {
    for (const part of Array.isArray(item?.parts) ? item.parts : []) {
      const inline = part?.inlineData ?? part?.inline_data;
      if (!inline) continue;
      const data = typeof inline.data === 'string' ? inline.data : null;
      hashes.push(data ? createHash('sha256').update(Buffer.from(data, 'base64')).digest('hex') : null);
    }
  }
  return hashes;
}

export function registerVisionWire(pi, {
  log = defaultLog,
  requestDefaultTier = process.env.ATTENDANCE_REQUEST_DEFAULT_TIER === '1',
} = {}) {
  let attemptCompleted = false;
  let chatCompletion = null;
  let geminiCompletion = null;

  pi.on('before_provider_request', ({ payload }, ctx) => {
    attemptCompleted = false;
    chatCompletion = null;
    geminiCompletion = null;
    const hashes = pngHashes(payload);
    const rawEffort = payload?.reasoning?.effort ?? payload?.reasoning_effort ?? payload?.config?.thinkingConfig?.thinkingLevel ?? null;
    const effort = typeof rawEffort === 'string' ? rawEffort.toLowerCase() : rawEffort ?? null;
    const toolCount = Array.isArray(payload?.tools) ? payload.tools.length : 0;
    const next = requestDefaultTier ? { ...payload, service_tier: 'default' } : payload;
    log({
      event: 'request',
      provider: ctx?.model?.provider ?? null,
      model: next?.model ?? payload?.model ?? null,
      effort,
      service_tier: next?.service_tier ?? null,
      tool_count: toolCount,
      images: hashes,
    });
    return next;
  });

  pi.on('provider_stream_event', (event, ctx) => {
    const data = event?.data;
    if (!data || typeof data !== 'object') return;
    const provider = event.provider ?? ctx?.model?.provider ?? null;
    if (data.type === 'response.completed' && data.response) {
      const r = data.response;
      attemptCompleted = true;
      log({
        event: 'completed',
        provider,
        id: r.id ?? null,
        model: r.model ?? null,
        service_tier: r.service_tier ?? null,
        finish_reason: r.finish_reason ?? null,
        input_tokens: r.usage?.input_tokens,
        output_tokens: r.usage?.output_tokens,
        reasoning_tokens: r.usage?.output_tokens_details?.reasoning_tokens ?? null,
      });
      return;
    }
    if (Array.isArray(data.choices) || data.object === 'chat.completion.chunk') {
      chatCompletion ??= { provider, id: null, model: null, service_tier: null, finish_reason: null, usage: null };
      if (provider) chatCompletion.provider = provider;
      if (data.id) chatCompletion.id = data.id;
      if (data.model) chatCompletion.model = data.model;
      if (data.service_tier != null) chatCompletion.service_tier = data.service_tier;
      const finish = data.choices?.[0]?.finish_reason;
      if (finish) chatCompletion.finish_reason = finish;
      if (data.usage) chatCompletion.usage = data.usage;
    }
    // Gemini SDK stream chunks (opencode-go/gemini-4-argon): candidates/usageMetadata.
    if (Array.isArray(data.candidates)) {
      geminiCompletion ??= { provider, id: null, model: null, service_tier: null, finish_reason: null, usage: null };
      if (provider) geminiCompletion.provider = provider;
      if (data.responseId) geminiCompletion.id = data.responseId;
      if (data.modelVersion) geminiCompletion.model = data.modelVersion;
      const candidate = data.candidates[0];
      if (candidate?.finishReason) geminiCompletion.finish_reason = String(candidate.finishReason).toLowerCase();
      if (data.usageMetadata) geminiCompletion.usage = data.usageMetadata;
    }
  });

  pi.on('agent_end', () => {
    if (!attemptCompleted && chatCompletion?.finish_reason === 'stop') {
      attemptCompleted = true;
      const usage = chatCompletion.usage;
      log({
        event: 'completed',
        provider: chatCompletion.provider,
        id: chatCompletion.id,
        model: chatCompletion.model,
        service_tier: chatCompletion.service_tier,
        finish_reason: chatCompletion.finish_reason,
        input_tokens: usage?.prompt_tokens ?? usage?.input_tokens,
        output_tokens: usage?.completion_tokens ?? usage?.output_tokens,
        reasoning_tokens: usage?.completion_tokens_details?.reasoning_tokens ??
          usage?.output_tokens_details?.reasoning_tokens ?? null,
      });
    }
    if (!attemptCompleted && geminiCompletion?.finish_reason === 'stop') {
      attemptCompleted = true;
      const usage = geminiCompletion.usage;
      log({
        event: 'completed',
        provider: geminiCompletion.provider,
        id: geminiCompletion.id,
        model: geminiCompletion.model,
        service_tier: null,
        finish_reason: geminiCompletion.finish_reason,
        input_tokens: usage?.promptTokenCount,
        output_tokens: usage?.candidatesTokenCount,
        reasoning_tokens: usage?.thoughtsTokenCount ?? null,
      });
    }
    chatCompletion = null;
    geminiCompletion = null;
  });
}

export default function wire(pi) {
  registerVisionWire(pi);
}
