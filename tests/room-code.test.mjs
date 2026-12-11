import test from 'node:test';
import assert from 'node:assert/strict';
import { generateRandomRoomCode, normalizeRoomCode, createRoomShareLink, parseRoomShareHash } from '../public/room-code.js';

test('suggested room code always contains four digits including leading zeros', () => {
  assert.equal(generateRandomRoomCode(values => { values[0] = 7; }), '0007');
  assert.equal(generateRandomRoomCode(values => { values[0] = 12345; }), '2345');
  assert.match(generateRandomRoomCode(), /^\d{4}$/);
});

test('single room code accepts numeric or custom alphanumeric values', () => {
  assert.equal(normalizeRoomCode(' 5832 '), '5832');
  assert.equal(normalizeRoomCode(' home2026 '), 'HOME2026');
  assert.equal(normalizeRoomCode('8888'), '8888');
  for (const invalid of ['abc', 'with-space', 'room_name', 'toolong0123456789', '']) {
    assert.throws(() => normalizeRoomCode(invalid));
  }
});


test('room invitation round trips only normalized code, without credentials or query', () => {
  const link = createRoomShareLink('https://test.example/?qa=1&debug=1#other', ' home2026 ');
  assert.equal(link, 'https://test.example/#room=HOME2026');
  assert.equal(parseRoomShareHash(new URL(link).hash), 'HOME2026');
  assert.equal(parseRoomShareHash('#room=0007'), '0007');
  assert.equal(parseRoomShareHash('#room=abcD'), 'ABCD');
  assert.equal(createRoomShareLink('http://127.0.0.1:8765', '0007'), 'http://127.0.0.1:8765/#room=0007');
  assert.throws(() => createRoomShareLink('file:///tmp/a', '0007'));
  assert.throws(() => createRoomShareLink('https://test.example', 'bad!'));
});

test('malformed, ambiguous or unrelated fragments are not invitations', () => {
  for (const invalid of [undefined,null,'','#room=abc','#room=12345678901234567',
    '#room=ABC%44','#room=ABCD&token=secret','#room=ABCD#other','#room=ABCD\n',
    '#room= AB12','#ROOM=ABCD','#other=ABCD','room=ABCD']) {
    assert.equal(parseRoomShareHash(invalid), null, String(invalid));
  }
});
