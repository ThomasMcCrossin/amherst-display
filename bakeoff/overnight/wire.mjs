// Local to one no-tools overnight Pi call. Never record prompts, tokens, credentials or headers.
import { appendFileSync } from 'node:fs';

const defaultLog = row => appendFileSync(process.env.OVERNIGHT_WIRE, JSON.stringify(row) + '\n', { mode: 0o600 });

export function registerWire(pi, {
  log = defaultLog,
  requestDefaultTier = process.env.OVERNIGHT_REQUEST_DEFAULT_TIER === '1',
} = {}) {
  let attemptCompleted = false;
  let chatCompletion = null;

  pi.on('before_provider_request', ({ payload }, ctx) => {
    attemptCompleted = false;
    chatCompletion = null;
    const next = requestDefaultTier ? { ...payload, service_tier: 'default' } : payload;
    const rawEffort = next.reasoning?.effort ?? next.reasoning_effort ?? next.config?.thinkingConfig?.thinkingLevel ?? null;
    const effort = typeof rawEffort === 'string' ? rawEffort.toLowerCase() : rawEffort ?? null;
    const toolCount = Array.isArray(next.tools) ? next.tools.length : 0;
    log({
      event: 'request',
      provider: ctx?.model?.provider ?? null,
      model: next.model ?? null,
      effort,
      configured_tier: 'default',
      wire_service_tier: next.service_tier ?? null,
      tool_count: toolCount,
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
        usage: r.usage ?? null,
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
  });

  pi.on('agent_end', () => {
    if (!attemptCompleted && chatCompletion?.finish_reason === 'stop') {
      attemptCompleted = true;
      log({
        event: 'completed',
        provider: chatCompletion.provider,
        id: chatCompletion.id,
        model: chatCompletion.model,
        service_tier: chatCompletion.service_tier,
        finish_reason: chatCompletion.finish_reason,
        usage: chatCompletion.usage,
      });
    }
    chatCompletion = null;
  });
}

export default function wire(pi) {
  registerWire(pi);
}
