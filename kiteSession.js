// kiteSession.js
// Provides the daily Kite access token to build-candle.js.
//
// Priority:
//   1. .env override (ZERODHA_API_KEY + ZERODHA_ACCESS_TOKEN) — standalone mode
//   2. Pull from zeroda-execution's logged-in session:
//      GET {ZERODHA_EXECUTION_URL}/auth/session
//
// Call waitForSession() once at startup; call invalidateSession() when Kite
// rejects the token (403 / TokenException) so the next call re-pulls.

const KITE_BASE_URL = "https://api.kite.trade";
const KITE_VERSION = "3";

const EXEC_URL = process.env.ZERODHA_EXECUTION_URL || "http://localhost:5002";

let cachedSession = null; // { apiKey, accessToken, userId, source }

function sessionFromEnv() {
  const apiKey = process.env.ZERODHA_API_KEY;
  const accessToken = process.env.ZERODHA_ACCESS_TOKEN;
  if (apiKey && accessToken) {
    return {
      apiKey,
      accessToken,
      userId: process.env.ZERODHA_USER_ID || null,
      source: "env",
    };
  }
  return null;
}

async function pullSessionFromExecution() {
  try {
    const headers = {};
    if (process.env.INTERNAL_SESSION_TOKEN) {
      headers["x-internal-token"] = process.env.INTERNAL_SESSION_TOKEN;
    }

    const res = await fetch(`${EXEC_URL}/auth/session`, { headers });
    if (!res.ok) {
      console.error(`[SESSION] ${EXEC_URL}/auth/session returned HTTP ${res.status}`);
      return null;
    }

    const data = await res.json();
    if (data.isLoggedIn && data.apiKey && data.accessToken) {
      return {
        apiKey: data.apiKey,
        accessToken: data.accessToken,
        userId: data.userId || null,
        source: "execution",
      };
    }

    return null; // execution server up but nobody logged in yet
  } catch (error) {
    console.error(`[SESSION] Cannot reach zeroda-execution at ${EXEC_URL}:`, error.message);
    return null;
  }
}

// Returns cached session or fetches once. null = not logged in yet.
async function getSession() {
  if (cachedSession) return cachedSession;

  cachedSession = sessionFromEnv() || (await pullSessionFromExecution());

  if (cachedSession) {
    console.log(`[SESSION] Kite session acquired (source: ${cachedSession.source}, user: ${cachedSession.userId || "?"})`);
  }

  return cachedSession;
}

// Block until a session exists (polls zeroda-execution while logged out)
async function waitForSession(pollMs = 15000) {
  let session = await getSession();

  while (!session) {
    console.log(`[SESSION] No Kite login yet — log in via the dashboard Zerodha card. Retrying in ${pollMs / 1000}s...`);
    await new Promise((resolve) => setTimeout(resolve, pollMs));
    session = await getSession();
  }

  return session;
}

// Drop the cached session (token expired / rejected) so next getSession() re-pulls
function invalidateSession() {
  if (cachedSession && cachedSession.source === "env") {
    // env token can't be re-pulled — keep it, nothing better to fall back to
    console.error("[SESSION] env-provided token rejected — update ZERODHA_ACCESS_TOKEN in .env");
    return;
  }
  cachedSession = null;
  console.log("[SESSION] Session invalidated — will re-pull from zeroda-execution");
}

// Minimal Kite REST helper (same style as zeroda-execution's kiteRequest)
async function kiteRequest(endpoint, { method = "GET", body = null } = {}) {
  const session = await getSession();
  if (!session) {
    throw new Error("No Kite session — login required");
  }

  const headers = {
    "X-Kite-Version": KITE_VERSION,
    Authorization: `token ${session.apiKey}:${session.accessToken}`,
  };

  const options = { method, headers };

  if (body) {
    headers["Content-Type"] = "application/x-www-form-urlencoded";
    options.body = typeof body === "string" ? body : new URLSearchParams(body).toString();
  }

  const response = await fetch(`${KITE_BASE_URL}${endpoint}`, options);
  const text = await response.text();

  let result;
  try {
    result = JSON.parse(text);
  } catch {
    throw new Error(`Invalid JSON from Kite (${response.status}): ${text.slice(0, 200)}`);
  }

  if (result.status === "error") {
    const err = new Error(result.message || `Kite API error on ${endpoint}`);
    err.errorType = result.error_type;
    err.httpStatus = response.status;
    throw err;
  }

  return result;
}

module.exports = {
  getSession,
  waitForSession,
  invalidateSession,
  kiteRequest,
};
