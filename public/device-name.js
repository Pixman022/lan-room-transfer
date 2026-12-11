export const DEVICE_NAME_KEY = 'lan-room-device-name';

// Keep palette order stable: names map to the same planet on every device.
const avatarPalettes = [
  ['Blue', '#d9efff', '#91b9ea', '#52689f'],
  ['Amber', '#fff0c7', '#e8b66b', '#ab7050'],
  ['Coral', '#ffe1c7', '#ee9d91', '#ab668b'],
  ['Silver', '#f9faff', '#c5c9d9', '#878ca5'],
  ['Violet', '#eedcff', '#b398e0', '#7361a5'],
  ['Mint', '#e5ffdf', '#9fd3bc', '#568e91'],
  ['Peach', '#fff1d8', '#edb7a0', '#b98091'],
  ['Rose', '#ffe3ed', '#de92b4', '#9b6087'],
  ['Golden', '#fff6c3', '#dbc384', '#ae9460'],
  ['Indigo', '#dde5ff', '#959cd9', '#575588'],
  ['Sky', '#e8fbff', '#99cbdc', '#5686ad'],
  ['Teal', '#dcf4eb', '#86b9b8', '#427c8c'],
];
const spaceNames = [
  'Moon', 'Star', 'Comet', 'Planet', 'Nova', 'Cloud',
  'Nebula', 'Meteor', 'Halo', 'Dawn', 'Dusk', 'Ray',
];

// Old versions generated Chinese label + four digits. Migrate those defaults,
// but keep user-edited names (including manually chosen Chinese names) intact.
const legacyGeneratedName = /^(?:海豚|云雀|松鼠|流星|银杏|星河|海风|山岚|晨光|蓝鲸)-\d{4}$/;

// Friendly display names, never authentication credentials.
export function generateDeviceName(random = Math.random) {
  const color = avatarPalettes[Math.floor(random() * avatarPalettes.length)][0];
  const object = spaceNames[Math.floor(random() * spaceNames.length)];
  return `${color} ${object}`;
}

// The name is a deterministic seed, not CSS input. Only fixed palette colors
// and bounded numeric coordinates enter the generated CSS.
export function deviceAvatar(name) {
  const seed = String(name).trim().replace(/\s+/g, ' ').toLowerCase();
  const words = seed.split(' ');
  let hash = 2166136261;
  for (let i = 0; i < seed.length; i++) {
    hash = Math.imul(hash ^ seed.charCodeAt(i), 16777619) >>> 0;
  }
  const namedColor = avatarPalettes.findIndex(([color]) => color.toLowerCase() === words[0]);
  const namedObject = words.length === 2 ? spaceNames.findIndex(object => object.toLowerCase() === words[1]) : -1;
  const colorIndex = namedColor >= 0 ? namedColor : hash % avatarPalettes.length;
  const objectIndex = namedObject >= 0 ? namedObject : Math.floor(hash / avatarPalettes.length) % spaceNames.length;
  const [, light, mid, edge] = avatarPalettes[colorIndex];
  const mix = avatarPalettes[(colorIndex + 3 + objectIndex % 5) % avatarPalettes.length][2];
  const x = 24 + objectIndex % 4 * 10;
  const y = 17 + objectIndex % 3 * 8;
  return [
    'radial-gradient(circle at 23% 16%, rgba(255,255,255,.65), transparent 61%)',
    `radial-gradient(circle at 73% 76%, ${mix}b8, transparent 58%)`,
    `radial-gradient(circle at ${x}% ${y}%, ${light} 0%, ${mid} 48%, ${edge} 100%)`,
  ].join(', ');
}

export function getOrCreateDeviceName(storage, random = Math.random) {
  let saved;
  try { saved = storage?.getItem(DEVICE_NAME_KEY); }
  catch { /* Browser storage may be disabled. */ }
  if (typeof saved === 'string' && saved.trim() && saved.trim().length <= 40 &&
      !legacyGeneratedName.test(saved.trim())) {
    return saved.trim();
  }
  const generated = generateDeviceName(random);
  try { storage?.setItem(DEVICE_NAME_KEY, generated); }
  catch { /* Continue with an in-memory name. */ }
  return generated;
}
