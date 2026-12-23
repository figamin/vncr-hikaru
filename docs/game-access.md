# Lock a browser game behind Hikaru's /play

Instructions for an AI session (or a person) adding this lock to a web game. Everything needed is in this file; you don't need the bot's source code.

**Your task:** make the game's server refuse every request unless the visitor holds a valid access code from the Hikaru Discord bot. Don't change the bot.

## How it works

1. A member runs `/play` in Discord. Hikaru replies privately with a link: `https://host/game/?access=<code>`.
2. The game's server checks the code, stores it in a cookie, and redirects to the same page without the code in the address.
3. Every later request is checked against the cookie. When the code expires, the visitor gets the access page and has to run `/play` again.

The bot and the game share one static key. The code contains its own expiry time and is signed with that key, so the game never contacts the bot and stores nothing.

## Code format (v1)

```
code      = <expiry> "." <signature>
expiry    = unix time in seconds, 10 digits
signature = lowercase hex HMAC-SHA256(key, "hikaru-access:v1:" + expiry)
```

- `key` is the value of `GAME_ACCESS_KEY`: 64 hex characters, **used as plain text. Do not hex-decode it.**
- A code is valid when the signature matches (constant-time comparison) and `expiry` is later than now.

Test vector:

```
key  = 9c30a43eb48a15b0b6b9cfb7e04b8d9a6f1fc6f6f1f2f9d5d9d2ad1c0f7ab3e1
code = 2000000000.082d4a8c5bc456ed63df75b1f234ea0e5674c311892ef65d16f6030a3c3a33aa
```

Valid at time 1999999999, expired at 2000000000.

## Requirements

1. **Check on the server, before routing.** Cover everything: pages, scripts, game data, audio, APIs, WebSocket upgrades. A check in browser JavaScript protects nothing. A game on a purely static host (such as GitHub Pages) needs a small server or proxy in front that does the check.
2. **Read the key from `GAME_ACCESS_KEY`** (environment or the project's own config file). Never commit it, log it, or send it to the browser. Refuse to start if it is set but shorter than 32 characters. If it is unset, run without the lock, for local development, and say so in the startup log.
3. **`GET /?access=<code>`** on the start page:
   - valid: set the cookie and answer 303 to `./`;
   - valid, but the visitor's cookie lasts longer: keep the cookie, answer 303 to `./`;
   - invalid, but the visitor's cookie is valid: answer 303 to `./`;
   - otherwise: 401 with the access page and a note that the code is invalid or expired.
4. **Cookie:** named `<game>_access` (unique per game, since games may share a domain), value = the code, `HttpOnly; SameSite=Lax; Path=/; Max-Age=<seconds left>`, plus `Secure` when the visitor uses HTTPS. Behind a reverse proxy, read that from `X-Forwarded-Proto`. Check the signature and expiry on every request; don't rely on `Max-Age`.
5. **No valid code:** the start page answers 401 with the access page. Everything else answers a plain 401.
6. **Access page:** says to run `/play` with the Hikaru bot in Discord, and has a form (`GET ./`, field `access`) for pasting the code. Find the code anywhere in the pasted text, so a full link or a whole Discord message works too. Discord often opens links in its own built-in browser, so this is how people get into their normal one.
7. **`Cache-Control: no-store`** on the redirect, the access page and every 401. Protected files must not be `public` or cached by a CDN.
8. **Expiry during play:** a loaded page can keep running after access ends. Expose the seconds left (for example `accessLeft` in an existing config endpoint) and, in the page:
   - warn during the last ten minutes: "run `/play` in Discord and open the new link in this browser";
   - ask the server again before acting. A new link opened in another tab renews the shared cookie, and the visitor's clock may be wrong;
   - on a 401, save progress locally, then reload, which shows the access page. Don't act on a network error;
   - never delete saves because access ended.
9. If the game already has a site password, `GAME_ACCESS_KEY` replaces it. Refuse to start with both set.

## Ready-made gate for Bun or Node

Save as `access.mjs`. It covers requirements 3 to 7 (`title` is put into HTML as is, so pass a fixed string). Restyle the page to suit the game. For another language, port `checkCode` and confirm it with the test vector.

```js
// Gate for games unlocked by the Hikaru Discord bot (/play). No dependencies; works in Bun and Node.
// Code: "<expiry, unix seconds>.<hex HMAC-SHA256(key, 'hikaru-access:v1:<expiry>')>". The key is used as text.
// The bot and the site share the key, so the site checks a code by itself: no database and no call to the bot.
import crypto from 'node:crypto';

/** Expiry in unix seconds, or 0 if the text holds no valid, unexpired code. Accepts a whole link too. */
export function checkCode(key, text, now = Date.now() / 1000) {
  const m = /(?<!\d)(\d{10})\.([0-9a-f]{64})(?![0-9a-f])/.exec(text || ''); if (!m || +m[1] <= now) return 0;
  const want = crypto.createHmac('sha256', key).update(`hikaru-access:v1:${m[1]}`).digest();
  return crypto.timingSafeEqual(want, Buffer.from(m[2], 'hex')) ? +m[1] : 0;
}

const page = (title, message) => `<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>${title}</title>
<style>body{background:#15110e;color:#efe6da;font:16px/1.5 system-ui,sans-serif;display:grid;place-items:center;min-height:90vh;margin:0;padding:16px}main{max-width:420px}h1{font-size:22px;color:#d9a441}code{background:#3a2f25;padding:2px 6px;border-radius:4px}label{display:block;margin-top:24px}input,button{font:inherit;color:inherit;background:#1f1914;border:1px solid #6b5846;border-radius:5px;padding:8px}form div{display:flex;gap:8px;margin-top:4px}input{flex:1;min-width:0}button{background:#b3261e;cursor:pointer}</style>
<main><h1>${title}</h1>${message ? `<p role="alert"><strong>${message}</strong></p>` : ''}<p>You need an access link to play. In Discord, run <code>/play</code> with the Hikaru bot and open the link it gives you.</p>
<form action="./"><label for="code">Playing in a different browser? Paste the code from Hikaru, or Hikaru's whole message.</label><div><input id="code" name="access" autocomplete="off" required><button>Play</button></div></form></main></html>`;

/**
 * Returns gate({ path, query, cookies, https }) for one site. Call it before anything else is served.
 *   path: path as the site sees it ('/' is the start page); query: URLSearchParams; cookies: Cookie header.
 * Result: { left } = let the request through, access lasts `left` more seconds;
 *         { status, headers, body } = send this instead.
 */
export function createGate({ key, cookie, title }) {
  if (!key || key.length < 32) throw new Error('GAME_ACCESS_KEY must be the key shown by /manage_games in Discord');
  return ({ path, query, cookies = '', https = false }) => {
    const now = Math.floor(Date.now() / 1000), saved = cookies.split(';').map((c) => c.trim()).filter((c) => c.startsWith(`${cookie}=`));
    const has = Math.max(0, ...saved.map((c) => checkCode(key, c.slice(cookie.length + 1), now)));
    if (path === '/' && query.has('access')) {
      const code = query.get('access'), exp = checkCode(key, code, now), headers = { location: './', 'cache-control': 'no-store' };
      // Keep whichever code lasts longer, and take the code out of the address bar.
      if (exp > has) headers['set-cookie'] = `${cookie}=${/\d{10}\.[0-9a-f]{64}/.exec(code)[0]}; HttpOnly; SameSite=Lax; Path=/; Max-Age=${exp - now}${https ? '; Secure' : ''}`;
      if (exp || has) return { status: 303, headers, body: '' };
      return { status: 401, headers: { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-store' }, body: page(title, 'That code has expired or is not valid.') };
    }
    if (has) return { left: has - now };
    return path === '/' ? { status: 401, headers: { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-store' }, body: page(title) }
      : { status: 401, headers: { 'content-type': 'text/plain', 'cache-control': 'no-store' }, body: 'Access required' };
  };
}
```

With `node:http`:

```js
import { createGate } from './access.mjs';
const gate = process.env.GAME_ACCESS_KEY
  ? createGate({ key: process.env.GAME_ACCESS_KEY, cookie: 'mygame_access', title: 'My Game' })
  : null;

// First thing in the request handler:
const u = new URL(req.url, 'http://x');
let accessLeft = null; // seconds left, for the config endpoint
if (gate) {
  const g = gate({
    path: decodeURIComponent(u.pathname), query: u.searchParams,
    cookies: req.headers.cookie, https: req.headers['x-forwarded-proto'] === 'https',
  });
  if (g.status) { res.writeHead(g.status, g.headers); return res.end(g.body); }
  accessLeft = g.left;
}
```

With `Bun.serve`, take the same values from `new URL(request.url)` and `request.headers`, and return `new Response(g.body, { status: g.status, headers: g.headers })`.

In the page:

```js
let endsAt = Infinity; // after loading the config: if (accessLeft != null) endsAt = Date.now() + accessLeft * 1000
setInterval(async () => {
  if (endsAt - Date.now() > 600000) return;
  let r; try { r = await fetch('api/config', { cache: 'no-store' }); } catch { return; }
  if (r.status === 401) { await saveProgressLocally(); location.reload(); return; }
  if (!r.ok) return;
  endsAt = Date.now() + (await r.json()).accessLeft * 1000;
  showWarning(endsAt - Date.now() < 600000); // hides it again after a renewal
}, 15000);
```

The gate expects paths as `/`, `/main.js` and so on. If the server sees its own prefix (`/game/main.js`), remove it before calling the gate. If a proxy strips the prefix, the cookie applies to the whole domain unless the proxy rewrites it (nginx: `proxy_cookie_path / /game/;`).

## Tests to write

- The test vector, before and after its expiry.
- Rejected: empty, malformed, expired, wrong key, changed expiry, extra digits.
- Without a cookie: 401 for the start page, a script, a game data file and an API route.
- `/?access=<valid>` gives 303, `Location: ./` and the cookie; the cookie then opens everything.
- `/?access=<shorter>` with a longer cookie doesn't replace it.
- Expired cookie: 401.

To make codes for testing, sign them with any 64-character test key.

## When you are done

Tell the operator to do this; you can't do it for them:

1. In the Discord server that should offer the game, run (as a bot operator):
   `/manage_games action:Add or update game:<short-id> name:<title> url:<start page> hours:<link lifetime>`
   Add `role:` to limit it to one role. The URL must be the exact start page, usually with a trailing slash, because redirects can drop the `?access=` part.
2. Copy the `GAME_ACCESS_KEY` line from the private reply into the game server's settings and restart it.
3. Run `/play` and open the link. Then open the game in a private window and check that it shows the access page.

Give the operator those commands with this game's real id, title and URL filled in.

## Limits to know about

- A link works for anyone who has it until it expires. Codes contain no user ID, so the game can't tell players apart.
- One link can't be cancelled early. A new key cancels them all, but keys come from the bot's `GAME_ACCESS_SECRET`, so changing that affects every game. For a single game, remove it and add it again under a new id.
- Files already downloaded to a player's browser stay there.
