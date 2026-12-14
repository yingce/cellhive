const encoder = new TextEncoder();
const lifetime = 15 * 60;
const storeName = 'credentials';
const slot = 'issuer';

function base64url(bytes) {
  return btoa(String.fromCharCode(...bytes)).replaceAll('+', '-').replaceAll('/', '_').replace(/=+$/, '');
}

function signingCrypto() {
  if (!globalThis.crypto?.subtle) {
    throw new Error('Issuer key sign-in requires HTTPS or a local loopback address.');
  }
  return globalThis.crypto.subtle;
}

export async function importIssuer(pattern, key) {
  const prefix = pattern.replace(/\*$/, '');
  if (pattern !== '*' && (!/^[a-zA-Z0-9_.-]+$/.test(prefix) || prefix === '.' || prefix.startsWith('__') ||
      prefix.includes('..') || /^[0-9a-f]{32}$/i.test(pattern))) {
    throw new Error('Enter the namespace pattern used to create this issuer key.');
  }
  if (!/^[A-Za-z0-9_-]{43}$/.test(key)) {
    throw new Error('Enter a 32-byte base64url issuer key.');
  }
  const bytes = Uint8Array.from(atob(key.replaceAll('-', '+').replaceAll('_', '/')), char => char.charCodeAt(0));
  try {
    if (base64url(bytes) !== key) throw new Error('Enter a canonical base64url issuer key.');
    const signingKey = await signingCrypto().importKey('raw', bytes, { name: 'HMAC', hash: 'SHA-256' }, false, ['sign']);
    return { pattern, signingKey };
  } finally {
    bytes.fill(0);
  }
}

export function issuerTokenSource({ pattern, signingKey }) {
  const header = base64url(encoder.encode(JSON.stringify({ alg: 'HS256', typ: 'JWT', kid: 'issuer/' + pattern })));
  let expires = 0;
  let token;
  return () => {
    const now = Math.floor(Date.now() / 1000);
    if (token && now < expires - 30) return token;
    expires = now + lifetime;
    const claims = { ver: 1, type: 'namespace', sub: 'Dashboard', aud: 'cellhive', iat: now, exp: expires, ns: [pattern] };
    const input = header + '.' + base64url(encoder.encode(JSON.stringify(claims)));
    token = signingCrypto().sign('HMAC', signingKey, encoder.encode(input))
      .then(signature => input + '.' + base64url(new Uint8Array(signature)))
      .catch(error => { token = undefined; throw error; });
    return token;
  };
}

async function credentialStore(mode, operation) {
  const database = await new Promise((resolve, reject) => {
    const request = indexedDB.open('cellhive-dashboard', 1);
    request.onupgradeneeded = () => request.result.createObjectStore(storeName);
    request.onsuccess = () => resolve(request.result);
    request.onerror = () => reject(request.error);
  });
  try {
    return await new Promise((resolve, reject) => {
      const transaction = database.transaction(storeName, mode);
      const request = operation(transaction.objectStore(storeName));
      transaction.oncomplete = () => resolve(request.result);
      transaction.onabort = () => reject(transaction.error);
    });
  } finally {
    database.close();
  }
}

export const readIssuer = () => credentialStore('readonly', store => store.get(slot));
export const rememberIssuer = issuer => credentialStore('readwrite', store => store.put(issuer, slot));
export const forgetIssuer = () => credentialStore('readwrite', store => store.delete(slot));
