import assert from "node:assert/strict";
import test from "node:test";
import { fetchToken, parseTokenResponse, TokenManager } from "../auth.js";
import { RociaDbError } from "../errors.js";

const CONFIG = { tokenUrl: "https://auth.example/token", clientId: "id", clientSecret: "secret" };

function json(body: unknown, status = 200): Response {
  return new Response(JSON.stringify(body), { status, headers: { "content-type": "application/json" } });
}

function counterFetch(bodies: (n: number) => Response | Promise<Response>): { fetch: typeof fetch; calls: () => number } {
  let calls = 0;
  return {
    fetch: (async () => {
      calls += 1;
      return bodies(calls);
    }) as typeof fetch,
    calls: () => calls,
  };
}

function isAuth(pattern?: RegExp) {
  return (error: unknown): boolean => {
    assert.ok(error instanceof RociaDbError);
    assert.equal(error.kind, "auth");
    if (pattern) assert.match(error.message, pattern);
    return true;
  };
}

async function quietly<T>(run: () => Promise<T>): Promise<T> {
  const original = console.warn;
  console.warn = () => undefined;
  try {
    return await run();
  } finally {
    console.warn = original;
  }
}

test("fetchToken posts the client-credentials form and returns the token", async () => {
  let seen: { url: unknown; body: string; method?: string } | undefined;
  const fake = (async (url: unknown, init?: RequestInit) => {
    seen = { url, body: String(init?.body), method: init?.method };
    return json({ access_token: "abc", expires_in: 600, token_type: "Bearer" });
  }) as typeof fetch;
  assert.deepEqual(await fetchToken(CONFIG, { fetch: fake }), { accessToken: "abc", expiresIn: 600, tokenType: "Bearer" });
  assert.equal(seen?.url, CONFIG.tokenUrl);
  assert.equal(seen?.method, "POST");
  assert.equal(seen?.body, "grant_type=client_credentials&client_id=id&client_secret=secret");
});

test("fetchToken: network failure, non-2xx and non-JSON are kind auth", async () => {
  const offline = (async () => {
    throw new Error("ECONNREFUSED");
  }) as typeof fetch;
  await assert.rejects(fetchToken(CONFIG, { fetch: offline }), isAuth(/token request failed: ECONNREFUSED/));
  await assert.rejects(fetchToken(CONFIG, { fetch: (async () => new Response("", { status: 401 })) as typeof fetch }), isAuth(/HTTP 401/));
  await assert.rejects(fetchToken(CONFIG, { fetch: (async () => new Response("<html>")) as typeof fetch }), isAuth(/not valid JSON/));
});

test("fetchToken: a hung IdP is cut off by the request timeout", async () => {
  const hung = ((_url: unknown, init?: RequestInit) =>
    new Promise<Response>((_resolve, reject) => {
      init?.signal?.addEventListener("abort", () => reject(init.signal!.reason));
    })) as typeof fetch;
  // AbortSignal.timeout's timer is unref'd; a real hung IdP holds a socket that keeps the
  // event loop alive, which this fake does not, so the test holds it open itself.
  const keepAlive = setInterval(() => undefined, 1_000);
  try {
    await assert.rejects(fetchToken(CONFIG, { fetch: hung, requestTimeoutMs: 20 }), isAuth());
  } finally {
    clearInterval(keepAlive);
  }
});

test("parseTokenResponse: lenient expires_in and a default token_type", async () => {
  assert.equal(parseTokenResponse({ access_token: "a", expires_in: 3600 }).tokenType, "Bearer");
  assert.equal(parseTokenResponse({ access_token: "a", expires_in: 3600.9 }).expiresIn, 3600);
  assert.equal(parseTokenResponse({ access_token: "a", expires_in: " 3600 " }).expiresIn, 3600);
  assert.equal(parseTokenResponse({ access_token: "a", expires_in: "12.5" }).expiresIn, 12);
  assert.equal(parseTokenResponse({ access_token: "a", expires_in: 1, token_type: "bearer" }).tokenType, "bearer");
  const assumed = await quietly(async () => parseTokenResponse({ access_token: "a" }));
  assert.equal(assumed.expiresIn, 300);
});

test("parseTokenResponse: a missing token or an unusable expires_in is kind auth", () => {
  for (const body of [
    null,
    [],
    {},
    { access_token: "" },
    { access_token: "a", expires_in: -1 },
    { access_token: "a", expires_in: "soon" },
    { access_token: "a", expires_in: true },
    { access_token: "a", expires_in: 1, token_type: 5 },
  ]) {
    assert.throws(() => parseTokenResponse(body), isAuth(), JSON.stringify(body));
  }
});

test("TokenManager.create fetches the first token; metadata carries it", async () => {
  const idp = counterFetch((n) => json({ access_token: `t${n}`, expires_in: 600, token_type: "Bearer" }));
  const manager = await TokenManager.create(CONFIG, { fetch: idp.fetch });
  assert.deepEqual(manager.metadata().get("authorization"), ["Bearer t1"]);
  assert.deepEqual(manager.metadata().get("authorization"), ["Bearer t1"]);
  assert.equal(idp.calls(), 1);
  await manager.refreshNow();
  assert.deepEqual(manager.metadata().get("authorization"), ["Bearer t2"]);
});

test("TokenManager.refreshInterval: two thirds of the lifetime, floored at 5 s, below the lifetime", async () => {
  for (const [expiresIn, expected] of [
    [600, 400_000],
    [3, 2_000],
    [1, 1_000],
    [9, 6_000],
    [6, 5_000],
  ] as const) {
    const manager = await TokenManager.create(CONFIG, {
      fetch: (async () => json({ access_token: "a", expires_in: expiresIn })) as typeof fetch,
    });
    assert.equal(manager.refreshInterval(), expected, `expires_in ${expiresIn}`);
  }
});

test("TokenManager.refreshNow coalesces concurrent callers, failure included", async () => {
  let release!: () => void;
  let fail = false;
  const idp = counterFetch(async (n) => {
    if (n === 1) return json({ access_token: "t1", expires_in: 600 });
    await new Promise<void>((resolve) => (release = resolve));
    return fail ? new Response("", { status: 503 }) : json({ access_token: `t${n}`, expires_in: 600 });
  });
  const manager = await TokenManager.create(CONFIG, { fetch: idp.fetch });

  const together = [manager.refreshNow(), manager.refreshNow(), manager.refreshNow()];
  await new Promise((resolve) => setImmediate(resolve));
  release();
  await Promise.all(together);
  assert.equal(idp.calls(), 2);

  fail = true;
  const failing = [manager.refreshNow(), manager.refreshNow()];
  await new Promise((resolve) => setImmediate(resolve));
  release();
  for (const attempt of failing) await assert.rejects(attempt, isAuth(/HTTP 503/));
  assert.equal(idp.calls(), 3);
  // The cached token survives a failed refresh, and a later caller makes its own attempt.
  assert.deepEqual(manager.metadata().get("authorization"), ["Bearer t2"]);
  fail = false;
  const later = manager.refreshNow();
  await new Promise((resolve) => setImmediate(resolve));
  release();
  await later;
  assert.equal(idp.calls(), 4);
});

test("TokenManager.ensureFresh refreshes only inside the margin", async () => {
  const idp = counterFetch((n) => json({ access_token: `t${n}`, expires_in: 10 }));
  const manager = await TokenManager.create(CONFIG, { fetch: idp.fetch });
  await manager.ensureFresh(5_000);
  assert.equal(idp.calls(), 1);
  await manager.ensureFresh(20_000);
  assert.equal(idp.calls(), 2);
});

test("TokenManager.spawnRefresh: requestRefresh wakes it; a failure backs off; stop() ends it", async () => {
  let failures = 1;
  const idp = counterFetch((n) => {
    if (n > 1 && failures > 0) {
      failures -= 1;
      return new Response("", { status: 500 });
    }
    return json({ access_token: `t${n}`, expires_in: 600 });
  });
  const manager = await TokenManager.create(CONFIG, { fetch: idp.fetch });
  const guard = manager.spawnRefresh(60_000);
  await quietly(async () => {
    manager.requestRefresh();
    for (let index = 0; index < 50 && idp.calls() < 2; index += 1) await new Promise((resolve) => setTimeout(resolve, 5));
    assert.equal(idp.calls(), 2, "the wake-up attempted a refresh (which failed)");
    // The failure is retried on a ~1 s backoff, not after the 60 s interval.
    for (let index = 0; index < 300 && idp.calls() < 3; index += 1) await new Promise((resolve) => setTimeout(resolve, 10));
    assert.equal(idp.calls(), 3);
  });
  assert.deepEqual(manager.metadata().get("authorization"), ["Bearer t3"]);
  guard.stop();
  manager.requestRefresh();
  await new Promise((resolve) => setTimeout(resolve, 20));
  assert.equal(idp.calls(), 3, "a stopped refresh no longer reacts to requestRefresh");
});
