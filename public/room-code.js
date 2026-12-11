// The initial suggestion does not reserve a room. The first entrant creates it.
export function generateRandomRoomCode(randomValues = values => crypto.getRandomValues(values)) {
  const bytes = new Uint32Array(1);
  randomValues(bytes);
  return String(bytes[0] % 10000).padStart(4, '0');
}

export function normalizeRoomCode(value) {
  const code = typeof value === 'string' ? value.trim().toUpperCase() : '';
  if (!/^[A-Z0-9]{4,16}$/.test(code)) {
    throw new Error('房间码需要 4–16 位字母或数字');
  }
  return code;
}


// A share link contains only an alphanumeric room code in the fragment.
// Fragments are not part of HTTP requests; no token, device ID, QA/debug
// flags or file metadata are copied. A link is not an authentication token.
export function createRoomShareLink(origin, value) {
  const url = new URL('/', origin);
  if (!['http:', 'https:'].includes(url.protocol)) throw Error('无效的网站地址');
  url.hash = 'room=' + normalizeRoomCode(value);
  return url.href;
}
export function parseRoomShareHash(hash) {
  const match = typeof hash === 'string' && /^#room=([A-Za-z0-9]{4,16})$/.exec(hash);
  return match && match[0].length === hash.length ? normalizeRoomCode(match[1]) : null;
}
