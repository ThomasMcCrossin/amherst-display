// Local to this one no-tools Pi call. Never record prompts, image bytes, tokens or headers.
import { appendFileSync } from 'node:fs';
import { pngHashes, registerVisionWire } from '../attendance/vision-wire.mjs';

export { pngHashes, registerVisionWire };

export default function wire(pi) {
  registerVisionWire(pi, {
    log: row => appendFileSync(process.env.WIN_PCT_WIRE, JSON.stringify(row) + '\n', { mode: 0o600 }),
    requestDefaultTier: process.env.WIN_PCT_REQUEST_DEFAULT_TIER === '1',
  });
}
