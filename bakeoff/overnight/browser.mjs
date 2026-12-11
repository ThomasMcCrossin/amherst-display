import assert from 'node:assert/strict';
import { chromium } from 'playwright';
import { setTimeout as delay } from 'node:timers/promises';
import path from 'node:path';

export function captureStories() {
  const panel = document.querySelector('.panel.active[data-key="stories"]');
  const cards = [...(panel?.querySelectorAll('.ic') ?? [])];
  if (!cards.length || cards.some(card => getComputedStyle(card).opacity !== '1')) return null;
  const screen = document.querySelector('#stage').getBoundingClientRect();
  const problems = [];
  const read = (card, selector) => card.querySelector(selector)?.textContent ?? null;
  for (const card of cards) {
    const outer = card.getBoundingClientRect();
    const headline = read(card, '.hl');
    if (outer.left < screen.left || outer.top < screen.top || outer.bottom > screen.bottom + 1 ||
        outer.right > screen.right + 1) problems.push(`Card outside stage: ${headline}`);
    for (const copy of card.querySelectorAll('.kd,.sv,.sl,.hl,.dt')) {
      const box = copy.getBoundingClientRect();
      const style = getComputedStyle(copy);
      // Fonts can extend a few pixels beyond their line box without losing a line.
      const lineHeight = Number.parseFloat(style.lineHeight) || Number.parseFloat(style.fontSize) || 16;
      const clippedLine = style.overflowY !== 'visible' && copy.scrollHeight > copy.clientHeight + lineHeight / 2;
      if (!copy.textContent.trim() || clippedLine || copy.scrollWidth > copy.clientWidth + 1 ||
          box.left < outer.left - 1 || box.right > outer.right + 1 ||
          box.top < outer.top - 1 || box.bottom > outer.bottom + 1) {
        problems.push(`Clipped or empty ${copy.className}: ${copy.textContent}`);
      }
    }
  }
  return { revision: document.documentElement.dataset.storylineRevision, problems,
    cards: cards.map(card => ({ headline: read(card, '.hl'), detail: read(card, '.dt'),
      value: read(card, '.sv'), label: read(card, '.sl') })) };
}

export function expectedPages(items) {
  const pages = [];
  for (let index = 0; index < items.length; index += 3) {
    const page = Array.from({ length: Math.min(items.length, 3) }, (_, slot) => items[(index + slot) % items.length]);
    pages.push(page.map(item => ({ headline: item.headline, detail: item.detail,
      value: item.stat?.value ?? null, label: item.stat?.label?.toUpperCase() ?? null })));
  }
  return pages;
}

const isBoard = url => {
  try {
    const parsed = new URL(url);
    return parsed.port === '8810' && /^\/designs\/hybrid\/(index\.html)?$/.test(parsed.pathname);
  } catch {
    return false;
  }
};
const isRotation = url => /^file:\/\/\/home\/canteenpi\/canteen-promo\/rotation\.html(?:[?#]|$)/.test(url);

async function frameIsOnScreen(page, frame) {
  if (frame === page.mainFrame()) return true;
  // The installed rotation displays its MHL board in one full-screen iframe.
  if (!isRotation(page.url()) || frame.parentFrame() !== page.mainFrame()) return false;
  const element = await frame.frameElement();
  return element.evaluate(iframe => {
    if (!iframe.checkVisibility({ checkOpacity: true, checkVisibilityCSS: true })) return false;
    const bounds = iframe.getBoundingClientRect();
    if (Math.abs(bounds.left) > 1 || Math.abs(bounds.top) > 1 ||
        Math.abs(bounds.right - innerWidth) > 1 || Math.abs(bounds.bottom - innerHeight) > 1) return false;
    const checkpoints = [[.1, .1], [.9, .1], [.5, .5], [.1, .9], [.9, .9]];
    return checkpoints.every(([x, y]) => document.elementFromPoint(x * innerWidth, y * innerHeight) === iframe);
  });
}

// The Pi showing another channel (a live stream, a promo) is an operator choice, not a fault:
// the run cannot prove the cards on screen, so it defers to the next tick instead of failing.
export class KioskTunedAway extends Error {
  constructor() {
    super('Pi is tuned away from Game TV rotation');
    this.name = 'KioskTunedAway';
  }
}

export async function openKiosk(endpoint) {
  const browser = await chromium.connectOverCDP(endpoint, { timeout: 10_000 });
  const context = browser.contexts()[0];
  const errors = [];
  const watch = page => {
    page.on('pageerror', error => {
      if (isBoard(page.url()) || /:8810\/designs\/hybrid\//.test(error.stack ?? '')) errors.push(error.message);
    });
    page.on('console', message => {
      if (message.type() === 'error' && /:8810\/designs\/hybrid\//.test(message.location().url)) errors.push(message.text());
    });
  };
  try {
    if (!context?.pages().some(page => isRotation(page.url()) || isBoard(page.url()))) throw new KioskTunedAway();
    context.on('page', watch);
    for (const page of context.pages()) watch(page);
  } catch (error) {
    await browser.close();
    throw error;
  }
  return {
    close: () => browser.close(),
    async verify(feed, directory) {
      const unseen = new Set(expectedPages(feed.items).map(page => JSON.stringify(page)));
      const deadline = Date.now() + 8 * 60_000;
      while (Date.now() < deadline) {
        assert.deepEqual(errors, [], 'Pi Chromium reported a board runtime error');
        for (const page of context.pages().filter(page => isRotation(page.url()) || isBoard(page.url()))) {
          for (const frame of page.frames().filter(frame => isBoard(frame.url()))) {
            let sample;
            try {
              if (await page.evaluate(() => document.visibilityState) !== 'visible') continue;
              if (!await frameIsOnScreen(page, frame)) continue;
              sample = await frame.evaluate(captureStories);
            } catch (error) {
              if (frame.isDetached() || /Execution context was destroyed/.test(error.message)) continue;
              throw error;
            }
            if (sample?.revision !== feed.generated_at) continue;
            assert.deepEqual(sample.problems, [], 'Pi story cards overflowed');
            if (unseen.delete(JSON.stringify(sample.cards))) {
              await page.screenshot({ path: path.join(directory, `pi-stories-${unseen.size + 1}.png`), timeout: 5_000 });
              if (!unseen.size) {
                assert.deepEqual(errors, [], 'Pi Chromium reported a board runtime error');
                return;
              }
            }
          }
        }
        await delay(1_000);
      }
      throw new Error(`Pi rotation did not display ${unseen.size} approved story page(s) within eight minutes`);
    },
  };
}
