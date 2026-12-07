#!/usr/bin/env node
'use strict';

const assert = require('node:assert/strict');
const { serve, fixture, within, launchBrowser } = require('./motion.cjs');
const playwright = require(process.env.PLAYWRIGHT_CORE || 'playwright-core');

async function memoryEditorPreservesNotesAcrossPinChanges(browser, origin, phone) {
  const original = { id: 'synthetic-note', scope: 'example:orchards', text: '  Label the sample crate.\nKeep its tag.  ',
    session_id: 'parent', enforced_by: 'review', updated_at: 1 };
  const writes = [];
  const error = 'The Always notes would exceed the 4,000-byte budget.';
  let notes = [original]; // This legacy row has none of the three new keys.
  let rejectSave = true;
  const f = await fixture(browser, origin, phone ? { width: 390, height: 844 } : { width: 1440, height: 1000 }, 'light',
    { choice: 'off', effective: 'off', os: 'no-preference' }, () => {}, {}, {
      path: '/settings/memory', ready: 'button:has-text("Edit")', instrumentation: false,
      layout: { tiles: [{ key: 2, columns: [{ key: 3, view: { view: 'settings', section: 'memory' } }],
        cursor: 0, active: 3, used: 3, back: [], forward: [], stack: 0, minimized: false }], focus: 0, next: 4, full: false },
      setup: async ({ context }) => {
        await context.route(/\/api\/v1\/memories(?:\/synthetic-note)?$/, async route => {
          const method = route.request().method();
          if (method === 'GET') return route.fulfill({ json: notes });
          const target = new URL(route.request().url()).pathname;
          const body = route.request().postDataJSON();
          writes.push({ method, target, body });
          if (rejectSave) return route.fulfill({ status: 400, json: { error } });
          const saved = { ...body, id: method === 'POST' ? 'added-note' : original.id, updated_at: notes.length + writes.length };
          notes = method === 'POST' ? [...notes, saved] : notes.map(note => note.id === saved.id ? saved : note);
          return route.fulfill({ json: saved });
        });
      },
    });
  try {
    const { page } = f;
    const section = page.getByRole('heading', { name: 'Memory', exact: true }).locator('xpath=ancestor::section[1]');
    const edit = section.getByRole('button', { name: 'Edit', exact: true });
    const save = section.getByRole('button', { name: 'Save note', exact: true });
    const saved = section.getByRole('status').filter({ hasText: 'Saved.' });
    const pinBadge = section.getByRole('list', { name: 'Saved notes' }).getByText('Always', { exact: true });
    const summary = section.getByLabel('Short rule or summary', { exact: true });
    const topic = section.getByLabel('Topic', { exact: true });
    const pin = section.getByRole('checkbox', { name: 'Always', exact: true });
    const body = section.getByLabel('Full note', { exact: true });
    const scope = section.getByLabel('Scope', { exact: true });
    await edit.click();
    await save.waitFor();
    assert.equal(await summary.count(), 1, 'memory editor offers a one-line rule or summary');
    assert.equal(await topic.inputValue(), '', 'legacy note has no topic');
    assert.equal(await pin.isChecked(), false, 'legacy note defaults to unpinned');
    assert.equal(await body.inputValue(), original.text);
    assert.equal(await scope.inputValue(), original.scope);

    const rule = 'Label each sample crate';
    await summary.fill(rule);
    await topic.fill('Harvest');
    await pin.check();
    assert.equal(writes.length, 0, 'changing presentation does not auto-save');
    await save.click();
    const alert = section.getByRole('alert');
    await alert.waitFor();
    assert.equal(await alert.textContent(), error, 'show the head validation message');
    assert.deepEqual(notes, [original], 'rejected pin leaves the saved row alone');
    assert.equal(await summary.inputValue(), rule, 'head rejection keeps the draft');
    assert.equal(await topic.inputValue(), 'Harvest');
    assert.equal(await pin.isChecked(), true);
    assert.equal(await body.inputValue(), original.text);
    assert.equal(await scope.inputValue(), original.scope);

    rejectSave = false;
    await save.click();
    await saved.waitFor();
    await section.getByText(rule, { exact: true }).waitFor();
    await pinBadge.waitFor();
    assert.deepEqual(writes.map(x => [x.method, x.target]), Array(2).fill(['PUT', '/api/v1/memories/synthetic-note']));
    assert.deepEqual(writes.at(-1).body, {
      ...original, summary: rule, topic: 'Harvest', always: true,
    }, 'pinning and adding metadata preserve every existing field and the exact body');
    const savedPin = notes[0];

    await edit.click();
    assert.equal(await summary.inputValue(), rule);
    assert.equal(await topic.inputValue(), 'Harvest');
    assert.equal(await pin.isChecked(), true);
    await pin.uncheck();
    await section.getByRole('button', { name: 'Cancel', exact: true }).click();
    assert.equal(writes.length, 2, 'cancel sends no edit');
    assert.equal(await summary.inputValue(), '', 'cancelling clears the editor');
    assert.equal(await topic.inputValue(), '');
    assert.equal(await scope.inputValue(), '');
    assert.equal(await body.inputValue(), '');
    await edit.click();
    assert.equal(await pin.isChecked(), true, 'cancelled unpin does not change the saved note');
    await pin.uncheck();
    await save.click();
    await saved.waitFor();
    await pinBadge.waitFor({ state: 'detached' });
    assert.equal(writes.length, 3);
    const unpin = writes.at(-1).body;
    assert.deepEqual({ ...unpin, always: unpin.always ?? false }, { ...savedPin, always: false },
      'unpinning does not change text, scope, or other metadata');
    assert.equal(await summary.inputValue(), '', 'successful edit resets the add form');
    await body.fill('Use blue ties for the second sample.');
    await section.getByRole('button', { name: 'Add note', exact: true }).click();
    await section.getByText('Use blue ties for the second sample.', { exact: true }).waitFor();
    const added = writes.at(-1);
    assert.equal(added.method, 'POST');
    assert.equal(added.target, '/api/v1/memories');
    assert.equal(added.body.always ?? false, false, 'adding a note does not inherit Always');
    for (const key of ['id', 'summary', 'topic', 'scope', 'enforced_by']) assert.equal(added.body[key] ?? '', '', key);
    assert(await page.evaluate(() => document.documentElement.scrollWidth <= innerWidth), 'memory editor fits the viewport');
    assert.deepEqual(f.errors, []);
  } finally { await f.context.close(); }
}

(async () => {
  const { server, origin } = await serve();
  try {
    for (const engine of !process.env.ENGINE || process.env.ENGINE === 'both' ? ['chromium', 'webkit'] : [process.env.ENGINE]) {
      const browser = await launchBrowser(playwright, engine);
      try {
        for (const phone of [false, true]) {
          const label = `${engine} ${phone ? 'phone' : 'desktop'} memory editor preserves notes across pin changes`;
          await within(label, () => memoryEditorPreservesNotesAcrossPinChanges(browser, origin, phone));
          console.log(`PASS ${label}`);
        }
      } finally { await browser.close(); }
    }
  } finally { server.close(); }
})().catch(error => { console.error(error); process.exitCode = 1; });
