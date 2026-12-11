import test from 'node:test';
import assert from 'node:assert/strict';
import { DEVICE_NAME_KEY, deviceAvatar, generateDeviceName, getOrCreateDeviceName } from '../public/device-name.js';

function sequence(...numbers) {
  let index = 0;
  return () => numbers[index++];
}
function fakeStorage() {
  const values = new Map();
  return {
    values,
    getItem(key) { return values.get(key) ?? null; },
    setItem(key, value) { values.set(key, value); },
  };
}

test('first visit receives a Color + Space name, without unnecessary numeric suffix', () => {
  const storage = fakeStorage();
  const name = getOrCreateDeviceName(storage, sequence(0, 0));
  assert.equal(name, 'Blue Moon');
  assert.equal(storage.getItem(DEVICE_NAME_KEY), name);
  assert.match(name, /^[A-Z][a-z]+ [A-Z][a-z]+$/);
});

test('reload reuses stored user-chosen name', () => {
  const storage = fakeStorage();
  const name = getOrCreateDeviceName(storage, sequence(0.4, 0.1234));
  assert.equal(getOrCreateDeviceName(storage, () => 0.99), name);
  storage.setItem(DEVICE_NAME_KEY, 'My Tablet');
  assert.equal(getOrCreateDeviceName(storage, () => 0.99), 'My Tablet');
});

test('missing or blank stored name regenerates default', () => {
  const storage = fakeStorage();
  storage.setItem(DEVICE_NAME_KEY, '  ');
  assert.equal(getOrCreateDeviceName(storage, sequence(0, 1 / 12)), 'Blue Star');
});

test('migrate old generated Chinese name but preserve user-edited names', () => {
  const storage = fakeStorage();
  storage.setItem(DEVICE_NAME_KEY, '云雀-4827');
  assert.equal(getOrCreateDeviceName(storage, sequence(0, 0)), 'Blue Moon');
  storage.setItem(DEVICE_NAME_KEY, '我的电脑');
  assert.equal(getOrCreateDeviceName(storage, () => 0.99), '我的电脑');
});

test('storage disabled still returns a valid generated name', () => {
  const storage = {
    getItem() { throw new Error('access denied'); },
    setItem() { throw new Error('access denied'); },
  };
  assert.equal(getOrCreateDeviceName(storage, sequence(0, 0)), 'Blue Moon');
});

test('all 144 generated names are short, distinct and have distinct planet gradients', () => {
  const names = new Set();
  const avatars = new Set();
  for (let i = 0; i < 144; i += 1) {
    const name = generateDeviceName(sequence((Math.floor(i / 12) + .5) / 12, (i % 12 + .5) / 12));
    assert.ok(name.length <= 40);
    assert.match(name, /^[A-Z][a-z]+ [A-Z][a-z]+$/);
    names.add(name);
    avatars.add(deviceAvatar(name));
  }
  assert.equal(names.size, 144);
  assert.equal(avatars.size, 144);
});

test('planet palette follows the name, with a deterministic shape and accent', () => {
  const blueMoon = deviceAvatar('Blue Moon');
  assert.match(blueMoon, /#d9efff.*#91b9ea.*#52689f/);
  assert.match(deviceAvatar('Coral Nova'), /#ffe1c7.*#ee9d91.*#ab668b/);
  assert.notEqual(blueMoon, deviceAvatar('Blue Star'));
  assert.equal(blueMoon, deviceAvatar('  BLUE   moon  '));
  assert.equal(deviceAvatar('我的电脑'), deviceAvatar('我的电脑'));
  assert.match(deviceAvatar('My Laptop'), /^radial-gradient\(/);
  assert.doesNotMatch(deviceAvatar('url(https://example.com)'), /url\(|https:/);
});

test('keep stored legacy animal names; they may be user chosen', () => {
  const storage = fakeStorage();
  storage.setItem(DEVICE_NAME_KEY, 'Amber Bear');
  assert.equal(getOrCreateDeviceName(storage, () => 0), 'Amber Bear');
  assert.match(deviceAvatar('Amber Bear'), /^radial-gradient\(/);
});
