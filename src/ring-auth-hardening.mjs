import crypto from 'node:crypto';
import fs from 'node:fs';
import { createRequire } from 'node:module';
import os from 'node:os';
import path from 'node:path';

const require = createRequire(import.meta.url);
const restClientMod = require('ring-client-api/rest-client');
const utilMod = require('ring-client-api/util');

export function getDeterministicRingSystemId() {
  return (process.env.RING_SYSTEM_ID || '').trim() || `ring-hksv:${os.hostname()}`;
}

const PRE_CONNECT_ERROR_CODES = new Set([
  'ENOTFOUND',
  'EAI_AGAIN',
  'ECONNREFUSED',
  'ENETUNREACH',
  'EHOSTUNREACH',
  'ERR_SOCKET_BAD_PORT',
]);

const TRANSIENT_HTTP_STATUSES = new Set([408, 425, 429, 500, 502, 503, 504, 520, 521, 522, 523, 524]);

let hardeningInstalled = false;

/**
 * Pure Node.js RFC 6238 TOTP generator (Base32 secret -> 6-digit code) for optional zero-touch Ring 2FA self-healing.
 */
export function generateTotpCode(base32Secret, nowMs = Date.now()) {
  const alphabet = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ234567';
  const cleaned = String(base32Secret || '')
    .toUpperCase()
    .replace(/[\s=-]+/g, '');
  if (!cleaned) {
    throw new Error('Empty TOTP secret');
  }
  let bits = 0;
  let value = 0;
  const bytes = [];
  for (const ch of cleaned) {
    const idx = alphabet.indexOf(ch);
    if (idx === -1) {
      throw new Error('Invalid Base32 character in TOTP secret');
    }
    value = (value << 5) | idx;
    bits += 5;
    if (bits >= 8) {
      bytes.push((value >>> (bits - 8)) & 0xff);
      bits -= 8;
    }
  }
  const key = Buffer.from(bytes);
  const counter = BigInt(Math.floor(nowMs / 1000 / 30));
  const msg = Buffer.alloc(8);
  msg.writeBigUInt64BE(counter, 0);
  const hmac = crypto.createHmac('sha1', key).update(msg).digest();
  const offset = hmac[hmac.length - 1] & 0x0f;
  const binCode =
    ((hmac[offset] & 0x7f) << 24) |
    ((hmac[offset + 1] & 0xff) << 16) |
    ((hmac[offset + 2] & 0xff) << 8) |
    (hmac[offset + 3] & 0xff);
  return String(binCode % 1_000_000).padStart(6, '0');
}

export function loadRingCredentialsEnv(stateDir) {
  const credFile = path.join(stateDir, 'credentials.env');
  if (!fs.existsSync(credFile)) {
    return null;
  }
  const vals = {};
  for (const line of fs.readFileSync(credFile, 'utf8').split(/\r?\n/)) {
    const trimmed = line.trim();
    if (!trimmed || trimmed.startsWith('#') || !trimmed.includes('=')) continue;
    const idx = line.indexOf('=');
    const k = line.slice(0, idx).trim();
    const v = line.slice(idx + 1).trim();
    vals[k] = v;
  }
  if (!vals.RING_EMAIL || !vals.RING_PASSWORD) {
    return null;
  }
  return {
    email: vals.RING_EMAIL,
    password: vals.RING_PASSWORD,
    totpSecret: vals.RING_TOTP_SECRET || null,
  };
}

function defaultSleep(ms) {
  return new Promise((resolve) => {
    const t = setTimeout(resolve, ms);
    t.unref?.();
  });
}

/**
 * Patches `RingRestClient.prototype` in `ring-client-api` to eliminate the three root causes of token death:
 * 1. Never auto-retry a timed-out `POST /oauth/token` with a single-use refresh token (prevents mid-flight token double-spend).
 *    Uses a 60s socket timeout and only retries pre-connection DNS/TCP errors or HTTP 429/5xx responses.
 * 2. Never wipe `this.refreshToken` in memory on transient network/5xx errors; only mark invalid on explicit `400/401 invalid_grant`.
 * 3. Always clear `this._authPromise` when a transient failure occurs so `RingRestClient` never stays permanently wedged.
 */
export function installRingAuthHardening() {
  if (hardeningInstalled) return;
  hardeningInstalled = true;

  const Proto = restClientMod.RingRestClient?.prototype;
  if (!Proto) return;

  const origAuthDescriptor = Object.getOwnPropertyDescriptor(Proto, 'authPromise');
  if (origAuthDescriptor?.get) {
    Object.defineProperty(Proto, 'authPromise', {
      configurable: true,
      enumerable: origAuthDescriptor.enumerable,
      get() {
        if (!this._authPromise) {
          const p = this.getAuth();
          this._authPromise = p;
          p.then(({ expires_in }) => {
            const timeout = setTimeout(() => {
              if (this._authPromise === p) {
                this.clearPreviousAuth();
              }
            }, ((expires_in || 3600) - 60) * 1000);
            timeout.unref?.();
            this.timeouts?.push?.(timeout);
          }).catch(() => {
            if (this._authPromise === p) {
              this.clearPreviousAuth();
            }
          });
        }
        return this._authPromise;
      },
    });
  }

  const origGetAuth = Proto.getAuth;
  Proto.getAuth = async function hardenedGetAuth(twoFactorAuthCode) {
    if (!this.authConfig?.rt || twoFactorAuthCode) {
      return origGetAuth.call(this, twoFactorAuthCode);
    }

    const fetchFn = this._oauthFetchImpl || globalThis.fetch;
    const sleepFn = this._oauthSleepImpl || defaultSleep;
    const hardwareId = await this.hardwareIdPromise;
    const rt = this.authConfig.rt;
    const maxAttempts = 4;

    for (let attempt = 1; attempt <= maxAttempts; attempt++) {
      let response;
      try {
        response = await fetchFn('https://oauth.ring.com/oauth/token', {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            Accept: 'application/json',
            '2fa-support': 'true',
            '2fa-code': '',
            hardware_id: hardwareId,
            'User-Agent': 'android:com.ringapp',
          },
          body: JSON.stringify({
            client_id: 'ring_official_android',
            scope: 'client',
            grant_type: 'refresh_token',
            refresh_token: rt,
          }),
          signal: AbortSignal.timeout(60000),
        });
      } catch (netErr) {
        const errCode = netErr?.cause?.code || netErr?.code || '';
        // Only retry if TCP/DNS never connected (safe: single-use token was never transmitted).
        if (PRE_CONNECT_ERROR_CODES.has(errCode) && attempt < maxAttempts) {
          await sleepFn(5000 * attempt);
          continue;
        }
        throw new Error(`Transient network error refreshing Ring OAuth token (${errCode || netErr.message})`);
      }

      let body = null;
      try {
        const txt = await response.text();
        body = txt ? JSON.parse(txt) : {};
      } catch {
        body = {};
      }

      if (response.ok && body?.refresh_token && body?.access_token) {
        const oldRefreshToken = this.refreshToken;
        this.authConfig = {
          ...this.authConfig,
          rt: body.refresh_token,
          hid: hardwareId,
        };
        this.refreshToken = utilMod.toBase64(JSON.stringify(this.authConfig));
        this.onRefreshTokenUpdated.next({
          oldRefreshToken,
          newRefreshToken: this.refreshToken,
        });
        return {
          ...body,
          refresh_token: this.refreshToken,
        };
      }

      if (TRANSIENT_HTTP_STATUSES.has(response.status) && attempt < maxAttempts) {
        const retryAfterHdr = Number.parseInt(response.headers?.get?.('retry-after') || '', 10);
        const backoffMs =
          Number.isFinite(retryAfterHdr) && retryAfterHdr > 0
            ? Math.min(120_000, retryAfterHdr * 1000)
            : Math.min(60_000, 5000 * 2 ** (attempt - 1));
        await sleepFn(backoffMs);
        continue;
      }

      const isDefinitiveInvalidGrant =
        (response.status === 400 || response.status === 401) &&
        (body?.error === 'invalid_grant' || String(body?.error_description || '').toLowerCase().includes('invalid'));

      if (isDefinitiveInvalidGrant) {
        this.refreshToken = undefined;
        this.authConfig = undefined;
        throw new Error(
          'Refresh token is not valid.  Unable to authenticate with Ring servers.  See https://github.com/dgreif/ring/wiki/Refresh-Tokens',
        );
      }

      throw new Error(`Temporary Ring OAuth HTTP ${response.status} (${body?.error || 'unknown'})`);
    }
  };
}
