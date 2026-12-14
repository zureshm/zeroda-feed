require("dotenv").config();

const { KiteTicker } = require("kiteconnect");
const { getSession, waitForSession, invalidateSession } = require("./kiteSession");
const { loadInstruments, filterIndexOptions } = require("./loadInstruments");
const { fetchHistoricalCandles } = require("./fetchHistoricalCandles");

const STRATEGY_URL = process.env.STRATEGY_URL || "http://localhost:4000/evaluate";
const FEED_URL = process.env.FEED_SERVER_URL || `${FEED_URL}`;

// ---- Log push to server.js (port 2000) ----
const _bcOrigLog = console.log;
const _bcOrigError = console.error;
let _bcLogBatch = [];

function _bcFormatArgs(args) {
  return args.map(a => {
    if (typeof a === 'string') return a;
    try { return JSON.stringify(a); }
    catch { return require("util").inspect(a, { depth: 2 }); }
  }).join(' ');
}

console.log = (...args) => {
  _bcOrigLog(...args);
  _bcLogBatch.push(`[LOG] ${new Date().toLocaleTimeString()} ${_bcFormatArgs(args)}`);
};

console.error = (...args) => {
  _bcOrigError(...args);
  _bcLogBatch.push(`[ERR] ${new Date().toLocaleTimeString()} ${_bcFormatArgs(args)}`);
};

setInterval(() => {
  if (_bcLogBatch.length === 0) return;
  const batch = _bcLogBatch.splice(0);
  fetch(`${FEED_URL}/logs/candle-push`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ lines: batch }),
  }).catch(() => {});
}, 2000);

// Per-symbol candle building state (max 8 active strategy symbols)
// candleStateBySymbol[symbol] = {
//   currentCandle: null,
//   lastMinute: null,
//   completedCandles: [],
//   token: null,
// }
const candleStateBySymbol = {};

// ---- Nifty50 Index candle tracking (dedicated, always-on) ----
const NIFTY50_TOKEN = "256265"; // Kite NSE index instrument_token for NIFTY 50
const NIFTY50_MAX_CANDLES = 700;
let nifty50State = {
  currentCandle: null,
  lastMinute: null,
  completedCandles: [],
  volumeAtCandleStart: null,
  subscribed: false,
  historyLoaded: false,
};
// Full multi-day history kept for re-push to server.js (chart back-context)
let nifty50FullHistory = [];

// Always-on index signal streams fed to the strategy under fixed names.
// FAKE_CE = Nifty50 candles as-is. FAKE_PE = vertically mirrored around a
// fixed anchor (2× reference price) — index dump reads as an uptrend so
// PE signals align directionally.
const FAKE_CE_SYMBOL = "FAKE_CE";
const FAKE_PE_SYMBOL = "FAKE_PE";

let fakePeAnchor = null; // set once — 2× reference price for mirroring

function mirrorCandle(c) {
  if (fakePeAnchor == null) return { ...c };
  return {
    time: c.time,
    open: fakePeAnchor - c.open,
    high: fakePeAnchor - c.low,
    low: fakePeAnchor - c.high,
    close: fakePeAnchor - c.close,
    volume: c.volume || 0,
  };
}

// Track which strategy symbols are currently subscribed for candle building
let subscribedStrategySymbols = new Set();

// Track all watchlist token subscriptions for LTP
let subscribedWatchlistTokens = new Set();

// Keep wire-symbol <-> token maps in memory
let symbolToTokenMap = {};
let tokenToSymbolMap = {};
let lastHistoryFetchTimeBySymbol = {};
let lastSymbolTokenMapRefresh = 0;
let failedSymbolCooldown = {};

// Prevent overlapping subscribe calls when interval runs again before previous one finishes
let isSubscriptionInProgress = false;

// Active KiteTicker instance
let ticker = null;
let tickerConnected = false;
let currentAccessToken = null;

function formatMinute(timestamp) {
  const date = new Date(Number(timestamp));

  const year = date.getFullYear();
  const month = String(date.getMonth() + 1).padStart(2, "0");
  const day = String(date.getDate()).padStart(2, "0");
  const hours = String(date.getHours()).padStart(2, "0");
  const minutes = String(date.getMinutes()).padStart(2, "0");

  return `${year}-${month}-${day} ${hours}:${minutes}`;
}

function getNextMinute(minuteString) {
  const date = new Date(minuteString.replace(" ", "T") + ":00");

  date.setMinutes(date.getMinutes() + 1);

  const year = date.getFullYear();
  const month = String(date.getMonth() + 1).padStart(2, "0");
  const day = String(date.getDate()).padStart(2, "0");
  const hours = String(date.getHours()).padStart(2, "0");
  const minutes = String(date.getMinutes()).padStart(2, "0");

  return `${year}-${month}-${day} ${hours}:${minutes}`;
}

// Load instrument dump and build fast lookup maps
// Maps are keyed by BOTH the Angel-format wire symbol and the raw Kite
// tradingsymbol, so either form resolves to a token.
async function buildSymbolTokenMaps() {
  try {
    const rows = await loadInstruments();
    const indexOptions = filterIndexOptions(rows);

    symbolToTokenMap = {};
    tokenToSymbolMap = {};

    indexOptions.forEach((item) => {
      const token = String(item.token);

      // wire symbol (Angel format) — primary key
      symbolToTokenMap[item.symbol] = token;
      tokenToSymbolMap[token] = item.symbol;

      // raw Kite tradingsymbol — secondary key (covers Kite-format SENSEX strings)
      if (item.tradingsymbol && item.tradingsymbol !== item.symbol) {
        symbolToTokenMap[item.tradingsymbol] = token;
      }
    });

    lastSymbolTokenMapRefresh = Date.now();
    console.log("Symbol-token maps ready —", indexOptions.length, "index options");
  } catch (error) {
    console.error("Build symbol-token maps failed:", error.message);
  }
}

// Refresh maps if stale (older than 6 hours)
async function refreshSymbolTokenMapsIfNeeded() {
  const REFRESH_INTERVAL = 6 * 60 * 60 * 1000;
  if (Date.now() - lastSymbolTokenMapRefresh > REFRESH_INTERVAL) {
    await buildSymbolTokenMaps();
  }
}

// Read the active strategy symbols from local API server (array, max 8)
async function getActiveStrategySymbols() {
  try {
    const response = await fetch(`${FEED_URL}/active-strategy-symbols`);
    const data = await response.json();
    return Array.isArray(data.symbols) ? data.symbols : [];
  } catch (error) {
    console.error("Get active strategy symbols failed:", error.message);
    return [];
  }
}

// Fetch symbols explicitly removed by frontend (drains the queue)
async function getPendingRemovals() {
  try {
    const response = await fetch(`${FEED_URL}/pending-symbol-removals`);
    const data = await response.json();
    return Array.isArray(data.symbols) ? data.symbols : [];
  } catch (error) {
    return [];
  }
}

// Read full watchlist symbols from local API server
async function getWatchlistSymbols() {
  try {
    const response = await fetch(`${FEED_URL}/watchlist-symbols`);
    const data = await response.json();

    if (!Array.isArray(data.symbols)) {
      return [];
    }

    return data.symbols;
  } catch (error) {
    console.error("Get watchlist symbols failed:", error.message);
    return [];
  }
}

// Find token from in-memory symbol map
function getTokenForSymbol(symbol) {
  const token = symbolToTokenMap[symbol];

  if (!token) {
    console.error("Token not found for symbol:", symbol);
    return null;
  }

  return token;
}

// Report symbol history fetch status to server.js
async function reportSymbolHistoryStatus(symbol, status, candleCount = 0) {
  try {
    await fetch(`${FEED_URL}/symbol-history-status`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ symbol, status, candleCount }),
    });
  } catch (error) {
    // Non-critical — don't block on this
  }
}

// Send latest market time to local API server
async function sendMarketTime(minute) {
  try {
    await fetch(`${FEED_URL}/market-time`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
      },
      body: JSON.stringify({
        marketTime: minute,
      }),
    });
  } catch (error) {
    console.error("Send market time failed:", error.message);
  }
}

// Send latest live price to local API server
async function sendPriceUpdate(symbol, ltp, marketTime) {
  try {
    if (!symbol) {
      return;
    }

    await fetch(`${FEED_URL}/price-update`, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
      },
      body: JSON.stringify({
        symbol,
        ltp,
        marketTime,
      }),
    });
  } catch (error) {
    console.error("Send price update failed:", error.message);
  }
}

// Send completed candle to strategy for a specific symbol
async function sendCandleToStrategy(symbol, candle) {
  try {
    if (!symbol) {
      console.log("No symbol provided. Skipping candle send.");
      return;
    }

    const response = await fetch(STRATEGY_URL, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
      },
      body: JSON.stringify({
        symbol: symbol,
        candle: candle,
        mode: "live",
      }),
    });

    let data = null;

    try {
      data = await response.json();
    } catch (jsonError) {
      console.error("Strategy response is not valid JSON");
      return;
    }

    if (!response.ok) {
      console.error(`Strategy engine returned status ${response.status}`);
      console.error("Strategy error response:", data);
      return;
    }

    console.log(
      `Sent candle to strategy: ${candle.time} | ${symbol} | signal ${data.signal}`
    );
  } catch (error) {
    console.error("Strategy server unreachable. Candle send skipped.");
    console.error(error.message);
  }
}

async function sendHistoricalCandlesToStrategy(symbol, candles) {
  try {
    if (!symbol) {
      console.log("No symbol provided. Skipping history send.");
      return;
    }

    const response = await fetch(STRATEGY_URL, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
      },
      body: JSON.stringify({
        symbol: symbol,
        candles: candles,
        mode: "history",
      }),
    });

    let data = null;

    try {
      data = await response.json();
    } catch (jsonError) {
      console.error("Strategy response is not valid JSON (history)");
      return;
    }

    if (!response.ok) {
      console.error(`Strategy engine returned status ${response.status}`);
      console.error("Strategy error response:", data);
      return;
    }

    console.log(
      `Sent historical candles: ${candles.length} | ${symbol} | signal ${data.signal}`
    );
  } catch (error) {
    console.error("Strategy server unreachable (history).");
    console.error(error.message);
  }
}

function initCandleStateForSymbol(symbol, token) {
  candleStateBySymbol[symbol] = {
    currentCandle: null,
    lastMinute: null,
    completedCandles: [],
    token: String(token),
    volumeAtCandleStart: null,
  };
}

function removeCandleStateForSymbol(symbol) {
  delete candleStateBySymbol[symbol];
}

// ---- Kite tick extraction ----
// kiteconnect parses binary packets for us:
//   instrument_token (number), last_price (₹, already /100),
//   exchange_timestamp (Date), volume_traded (cumulative for day)

function extractTickToken(tick) {
  return String(tick.instrument_token || "");
}

function extractTickPrice(tick) {
  const rawPrice = Number(tick.last_price);

  if (!Number.isFinite(rawPrice) || rawPrice <= 0) {
    return null;
  }

  return rawPrice;
}

function extractTickCumulativeVolume(tick) {
  const rawVol = Number(tick.volume_traded);

  if (!Number.isFinite(rawVol) || rawVol < 0) {
    return null;
  }

  return rawVol;
}

function extractTickMinute(tick) {
  if (!tick.exchange_timestamp) {
    return null;
  }

  const ts = tick.exchange_timestamp instanceof Date
    ? tick.exchange_timestamp.getTime()
    : Number(tick.exchange_timestamp);

  if (!Number.isFinite(ts)) {
    return null;
  }

  return formatMinute(ts);
}

// Subscribe all watchlist symbols for LTP,
// and also keep active strategy symbols ready for candle building
async function subscribeToSymbols() {
  if (isSubscriptionInProgress) {
    return;
  }

  if (!tickerConnected || !ticker) {
    return;
  }

  isSubscriptionInProgress = true;

  try {
    await refreshSymbolTokenMapsIfNeeded();

    const activeStrategySymbols = await getActiveStrategySymbols();
    const watchlistSymbols = await getWatchlistSymbols();

    // --- Watchlist LTP subscriptions ---

    const watchlistTokensToAdd = [];

    for (const symbol of watchlistSymbols) {
      const token = getTokenForSymbol(symbol);

      if (!token) {
        continue;
      }

      if (!subscribedWatchlistTokens.has(token)) {
        watchlistTokensToAdd.push(token);
      }
    }

    if (watchlistTokensToAdd.length > 0) {
      console.log("Subscribing watchlist tokens:", watchlistTokensToAdd);

      try {
        const numericTokens = watchlistTokensToAdd.map((t) => Number(t));
        ticker.subscribe(numericTokens);
        ticker.setMode(ticker.modeFull, numericTokens);

        watchlistTokensToAdd.forEach((token) => {
          subscribedWatchlistTokens.add(token);
        });

        console.log("Watchlist LTP subscription success");
      } catch (error) {
        console.error("Watchlist subscription failed:", error.message);
      }
    }

    // --- Process explicit removals from server queue ---

    const pendingRemovals = await getPendingRemovals();
    for (const sym of pendingRemovals) {
      if (subscribedStrategySymbols.has(sym)) {
        console.log("Removing strategy symbol (explicit removal):", sym);
        removeCandleStateForSymbol(sym);
        subscribedStrategySymbols.delete(sym);
      }
    }

    // --- Add new strategy symbols ---

    for (const symbol of activeStrategySymbols) {
      if (subscribedStrategySymbols.has(symbol)) {
        continue;
      }

      let token = getTokenForSymbol(symbol);

      if (!token) {
        // Force refresh maps and retry once
        console.log(`[${symbol}] Token not found, refreshing instrument dump...`);
        await buildSymbolTokenMaps();
        token = getTokenForSymbol(symbol);
      }

      if (!token) {
        console.error("No token found for strategy symbol after refresh:", symbol);
        failedSymbolCooldown[symbol] = Date.now();
        continue;
      }

      // Cooldown for symbols that recently failed (avoid spamming every 1s)
      const lastFail = failedSymbolCooldown[symbol] || 0;
      if (Date.now() - lastFail < 30 * 1000) {
        continue;
      }

      console.log("New strategy symbol detected:", symbol);

      // Report loading status to server
      reportSymbolHistoryStatus(symbol, "loading");

      initCandleStateForSymbol(symbol, token);

      let subscriptionSuccess = false;

      // Fetch historical candles
      try {
        const nowTime = Date.now();
        const lastFetchTime = lastHistoryFetchTimeBySymbol[symbol] || 0;

        if (nowTime - lastFetchTime < 30 * 1000) {
          console.log("Skipping history fetch due to cooldown for:", symbol);
        } else {
          const retryDelays = [0, 10000, 10000, 10000];
          let historicalCandles = [];
          let fetchSuccess = false;

          for (let attempt = 0; attempt < retryDelays.length; attempt++) {
            if (retryDelays[attempt] > 0) {
              console.log(`[${symbol}] History fetch retry ${attempt}/${retryDelays.length - 1} in ${retryDelays[attempt] / 1000}s...`);
              await new Promise((resolve) => setTimeout(resolve, retryDelays[attempt]));
            }

            const now = new Date();

            const toDate =
              now.getFullYear() +
              "-" +
              String(now.getMonth() + 1).padStart(2, "0") +
              "-" +
              String(now.getDate()).padStart(2, "0") +
              " " +
              String(now.getHours()).padStart(2, "0") +
              ":" +
              String(now.getMinutes()).padStart(2, "0");

            const from = new Date(now.getTime() - 5 * 24 * 60 * 60 * 1000);

            const fromDate =
              from.getFullYear() +
              "-" +
              String(from.getMonth() + 1).padStart(2, "0") +
              "-" +
              String(from.getDate()).padStart(2, "0") +
              " " +
              String(from.getHours()).padStart(2, "0") +
              ":" +
              String(from.getMinutes()).padStart(2, "0");

            const fetchResult = await fetchHistoricalCandles({
              symbolToken: token,
              fromDate,
              toDate,
            });

            // Handle rate limit error — back off 30s before retry
            if (fetchResult && fetchResult.rateLimitError) {
              console.log(`[${symbol}] Rate limit detected, backing off 30s...`);
              await new Promise((resolve) => setTimeout(resolve, 30000));
              continue;
            }

            // Handle auth error — invalidate session and re-pull, then retry
            if (fetchResult && fetchResult.authError) {
              console.log(`[${symbol}] Auth error detected, refreshing session...`);
              invalidateSession();
              await getSession();
              continue; // Retry with fresh session
            }

            // Handle invalid token — refresh instrument dump and get fresh token
            if (fetchResult && fetchResult.invalidToken) {
              console.log(`[${symbol}] Invalid token detected, refreshing instrument dump...`);
              await buildSymbolTokenMaps();
              const newToken = getTokenForSymbol(symbol);
              if (newToken && newToken !== token) {
                console.log(`[${symbol}] Token updated: ${token} -> ${newToken}`);
                token = newToken;
                // Update candle state with new token
                if (candleStateBySymbol[symbol]) {
                  candleStateBySymbol[symbol].token = String(newToken);
                }
              }
              continue; // Retry with new token
            }

            historicalCandles = Array.isArray(fetchResult) ? fetchResult : [];

            if (historicalCandles.length > 0) {
              fetchSuccess = true;
              break;
            }

            console.log(`[${symbol}] History fetch attempt ${attempt + 1} returned 0 candles`);
          }

          console.log(`[${symbol}] Fetched historical candles:`, historicalCandles.length);

          if (fetchSuccess && historicalCandles.length > 0) {
            historicalCandles = historicalCandles.slice(-1200);
            await sendHistoricalCandlesToStrategy(symbol, historicalCandles);
            console.log(`[${symbol}] Historical candles sent to strategy (batch)`);
            lastHistoryFetchTimeBySymbol[symbol] = Date.now();
            reportSymbolHistoryStatus(symbol, "ready", historicalCandles.length);
          } else {
            console.log(`[${symbol}] All history fetch attempts failed or returned 0 candles`);
            reportSymbolHistoryStatus(symbol, "failed", 0);
          }
        }
      } catch (error) {
        console.error(`[${symbol}] Historical load failed:`, error.message);
      }

      // Delay before processing next symbol to avoid hitting API rate limit
      await new Promise((resolve) => setTimeout(resolve, 1000));

      // Subscribe token for tick data if not already subscribed
      if (!subscribedWatchlistTokens.has(String(token))) {
        try {
          const numericToken = Number(token);
          ticker.subscribe([numericToken]);
          ticker.setMode(ticker.modeFull, [numericToken]);

          subscribedWatchlistTokens.add(String(token));
          subscriptionSuccess = true;
          console.log(`[${symbol}] Subscription success:`, token);
        } catch (error) {
          console.error(`[${symbol}] Subscription failed:`, error.message);
        }
      } else {
        // Token already subscribed via watchlist, reuse it
        subscriptionSuccess = true;
      }

      if (subscriptionSuccess) {
        delete failedSymbolCooldown[symbol];
        subscribedStrategySymbols.add(symbol);
        console.log(`[${symbol}] Ready for candle building, token:`, token);
      } else {
        // Clean up so it can be retried on next interval
        removeCandleStateForSymbol(symbol);
        failedSymbolCooldown[symbol] = Date.now();
        console.error(`[${symbol}] Failed to subscribe. Will retry after cooldown.`);
      }
    }
  } catch (error) {
    console.error("Subscribe to symbols failed:", error.message);
  } finally {
    isSubscriptionInProgress = false;
  }
}

function handleTick(tick) {
  const price = extractTickPrice(tick);
  const minute = extractTickMinute(tick);
  const tickToken = extractTickToken(tick);
  const tickSymbol = tokenToSymbolMap[tickToken] || null;

  if (!price || !minute) {
    console.log("Tick ignored due to missing price/time:", tick);
    return [];
  }

  sendMarketTime(minute);
  sendPriceUpdate(tickSymbol, price, minute);

  // Only build candles for active strategy symbols
  if (!tickSymbol || !candleStateBySymbol[tickSymbol]) {
    return [];
  }

  const state = candleStateBySymbol[tickSymbol];

  const cumulativeVolume = extractTickCumulativeVolume(tick);

  if (!state.lastMinute) {
    state.lastMinute = minute;
    state.volumeAtCandleStart = cumulativeVolume;

    state.currentCandle = {
      time: minute,
      open: price,
      high: price,
      low: price,
      close: price,
      volume: 0,
    };

    console.log(`[${tickSymbol}] Started first candle:`, state.currentCandle);
    return [];
  }

  if (minute === state.lastMinute) {
    if (price > state.currentCandle.high) {
      state.currentCandle.high = price;
    }

    if (price < state.currentCandle.low) {
      state.currentCandle.low = price;
    }

    state.currentCandle.close = price;

    if (cumulativeVolume !== null && state.volumeAtCandleStart !== null) {
      state.currentCandle.volume = cumulativeVolume - state.volumeAtCandleStart;
    }

    return [];
  }

  const candlesToSend = [];

  if (cumulativeVolume !== null && state.volumeAtCandleStart !== null) {
    state.currentCandle.volume = cumulativeVolume - state.volumeAtCandleStart;
  }

  const finishedCandle = { ...state.currentCandle };
  state.completedCandles.push(finishedCandle);
  candlesToSend.push({ symbol: tickSymbol, candle: finishedCandle });

  console.log(`[${tickSymbol}] Completed candle:`, finishedCandle);
  console.log(`[${tickSymbol}] Completed candles count:`, state.completedCandles.length);

  let nextMinute = getNextMinute(state.lastMinute);

  while (nextMinute !== minute) {
    const fillerCandle = {
      time: nextMinute,
      open: finishedCandle.close,
      high: finishedCandle.close,
      low: finishedCandle.close,
      close: finishedCandle.close,
      volume: 0,
    };

    state.completedCandles.push(fillerCandle);
    candlesToSend.push({ symbol: tickSymbol, candle: fillerCandle });

    console.log(`[${tickSymbol}] Filled missing candle:`, fillerCandle);

    nextMinute = getNextMinute(nextMinute);
  }

  state.lastMinute = minute;
  state.volumeAtCandleStart = cumulativeVolume;

  state.currentCandle = {
    time: minute,
    open: price,
    high: price,
    low: price,
    close: price,
    volume: 0,
  };

  console.log(`[${tickSymbol}] Started new candle:`, state.currentCandle);

  return candlesToSend;
}

// ---- Nifty50 dedicated candle logic ----

function handleNifty50Tick(tick) {
  const price = extractTickPrice(tick);
  const minute = extractTickMinute(tick);
  const cumulativeVolume = extractTickCumulativeVolume(tick);

  if (!price || !minute) return;
  if (fakePeAnchor == null) fakePeAnchor = 2 * price;

  if (!nifty50State.lastMinute) {
    nifty50State.lastMinute = minute;
    nifty50State.volumeAtCandleStart = cumulativeVolume;
    nifty50State.currentCandle = {
      time: minute,
      open: price,
      high: price,
      low: price,
      close: price,
      volume: 0,
    };
    console.log("[NIFTY50] Started first candle:", nifty50State.currentCandle);
    pushNifty50Update();
    return;
  }

  if (minute === nifty50State.lastMinute) {
    if (price > nifty50State.currentCandle.high) nifty50State.currentCandle.high = price;
    if (price < nifty50State.currentCandle.low) nifty50State.currentCandle.low = price;
    nifty50State.currentCandle.close = price;

    if (cumulativeVolume !== null && nifty50State.volumeAtCandleStart !== null) {
      nifty50State.currentCandle.volume = Math.max(0, cumulativeVolume - nifty50State.volumeAtCandleStart);
    }

    pushNifty50Update();
    return;
  }

  // Minute changed — finalize current candle
  if (cumulativeVolume !== null && nifty50State.volumeAtCandleStart !== null) {
    nifty50State.currentCandle.volume = Math.max(0, cumulativeVolume - nifty50State.volumeAtCandleStart);
  }

  const finishedCandle = { ...nifty50State.currentCandle };
  nifty50State.completedCandles.push(finishedCandle);

  // Fill gaps
  const fakeBatch = [finishedCandle];
  let nextMinute = getNextMinute(nifty50State.lastMinute);
  while (nextMinute !== minute) {
    const fillerCandle = {
      time: nextMinute,
      open: finishedCandle.close,
      high: finishedCandle.close,
      low: finishedCandle.close,
      close: finishedCandle.close,
      volume: 0,
    };
    nifty50State.completedCandles.push(fillerCandle);
    fakeBatch.push(fillerCandle);
    nextMinute = getNextMinute(nextMinute);
  }

  // Trim to max
  if (nifty50State.completedCandles.length > NIFTY50_MAX_CANDLES) {
    nifty50State.completedCandles = nifty50State.completedCandles.slice(-NIFTY50_MAX_CANDLES);
  }

  nifty50State.lastMinute = minute;
  nifty50State.volumeAtCandleStart = cumulativeVolume;
  nifty50State.currentCandle = {
    time: minute,
    open: price,
    high: price,
    low: price,
    close: price,
    volume: 0,
  };

  console.log("[NIFTY50] Completed candle:", finishedCandle.time, "| Total:", nifty50State.completedCandles.length);
  pushNifty50Update();

  // Feed the always-on FAKE_CE / FAKE_PE strategy streams (fire-and-forget)
  for (const c of fakeBatch) {
    sendCandleToStrategy(FAKE_CE_SYMBOL, c);
    sendCandleToStrategy(FAKE_PE_SYMBOL, mirrorCandle(c));
  }
}

// Throttle: push at most once per 500ms
let _nifty50PushTimeout = null;
function pushNifty50Update() {
  if (_nifty50PushTimeout) return;
  _nifty50PushTimeout = setTimeout(() => {
    _nifty50PushTimeout = null;
    _doPushNifty50();
  }, 500);
}

function _doPushNifty50() {
  const payload = {
    completedCandles: nifty50State.completedCandles,
    currentCandle: nifty50State.currentCandle,
  };
  fetch(`${FEED_URL}/nifty50-candle-update`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  }).catch(() => {});
}

// Re-push NIFTY state periodically so a restarted server.js gets refilled
// even when no ticks are arriving (market closed / idle feed)
setInterval(() => {
  if (nifty50State.completedCandles.length > 0 || nifty50State.currentCandle) {
    _doPushNifty50();
  }
  // History refill: tiny count probe; heavy POST only when server lost it
  if (nifty50FullHistory.length > 0) {
    fetch(`${FEED_URL}/nifty50-history-count`)
      .then((r) => r.json())
      .then((d) => {
        if (!d || d.count === 0) {
          return fetch(`${FEED_URL}/nifty50-history`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ candles: nifty50FullHistory }),
          });
        }
      })
      .catch(() => {});
  }
}, 15000);

async function subscribeNifty50() {
  if (nifty50State.subscribed) return;
  if (!tickerConnected || !ticker) return;

  // Fetch historical candles for Nifty50 index
  if (!nifty50State.historyLoaded) {
    try {
      const now = new Date();
      const toDate =
        now.getFullYear() + "-" +
        String(now.getMonth() + 1).padStart(2, "0") + "-" +
        String(now.getDate()).padStart(2, "0") + " " +
        String(now.getHours()).padStart(2, "0") + ":" +
        String(now.getMinutes()).padStart(2, "0");

      const from = new Date(now.getTime() - 10 * 24 * 60 * 60 * 1000);
      const fromDate =
        from.getFullYear() + "-" +
        String(from.getMonth() + 1).padStart(2, "0") + "-" +
        String(from.getDate()).padStart(2, "0") + " " +
        String(from.getHours()).padStart(2, "0") + ":" +
        String(from.getMinutes()).padStart(2, "0");

      const historicalCandles = await fetchHistoricalCandles({
        symbolToken: NIFTY50_TOKEN,
        fromDate,
        toDate,
      });

      if (Array.isArray(historicalCandles) && historicalCandles.length > 0) {
        nifty50State.completedCandles = historicalCandles.slice(-NIFTY50_MAX_CANDLES);
        nifty50State.historyLoaded = true;
        nifty50FullHistory = historicalCandles;
        console.log("[NIFTY50] Historical candles loaded:", nifty50State.completedCandles.length);

        // Push the full fetched history to server.js so charts can show
        // multi-day context without bloating the live stream.
        fetch(`${FEED_URL}/nifty50-history`, {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ candles: historicalCandles }),
        }).catch((e) => console.error("[NIFTY50] History push failed:", e.message));

        pushNifty50Update();

        // Seed the always-on FAKE_CE / FAKE_PE strategy streams with index history
        const lastHistClose = Number(nifty50State.completedCandles[nifty50State.completedCandles.length - 1]?.close);
        if (Number.isFinite(lastHistClose) && lastHistClose > 0) fakePeAnchor = 2 * lastHistClose;
        await sendHistoricalCandlesToStrategy(FAKE_CE_SYMBOL, nifty50State.completedCandles);
        await sendHistoricalCandlesToStrategy(FAKE_PE_SYMBOL, nifty50State.completedCandles.map(mirrorCandle));
      } else {
        console.log("[NIFTY50] No historical candles returned");
      }
    } catch (error) {
      console.error("[NIFTY50] Historical fetch failed:", error.message);
    }
  }

  // Subscribe to Nifty50 index tick data
  try {
    const token = Number(NIFTY50_TOKEN);
    ticker.subscribe([token]);
    ticker.setMode(ticker.modeFull, [token]);
    nifty50State.subscribed = true;
    console.log("[NIFTY50] Subscription success:", NIFTY50_TOKEN);
  } catch (error) {
    console.error("[NIFTY50] Subscription failed:", error.message);
  }
}

let subscribeIntervalId = null;
let isRecreatingTicker = false;

// Resubscribe everything after a (re)connect
function resubscribeAll() {
  const tokens = new Set();

  tokens.add(Number(NIFTY50_TOKEN));
  for (const t of subscribedWatchlistTokens) tokens.add(Number(t));
  for (const sym of subscribedStrategySymbols) {
    const token = symbolToTokenMap[sym];
    if (token) tokens.add(Number(token));
  }

  const list = [...tokens];
  if (list.length === 0) return;

  try {
    ticker.subscribe(list);
    ticker.setMode(ticker.modeFull, list);
    console.log(`[WS] Resubscribed ${list.length} tokens after connect`);
  } catch (error) {
    console.error("[WS] Resubscribe failed:", error.message);
  }
}

// Kite rejects the session -> drop it and re-pull (e.g. token expired mid-day,
// or you logged in fresh on the dashboard after a TokenException)
async function handleAuthFailure() {
  if (isRecreatingTicker) return;
  isRecreatingTicker = true;

  console.error("[SESSION] Kite rejected session — invalidating and re-pulling...");

  invalidateSession();

  const session = await waitForSession();

  if (session.accessToken !== currentAccessToken) {
    console.log("[SESSION] New access token received — recreating ticker");
    try {
      if (ticker) ticker.disconnect();
    } catch {}
    connectTicker();
  } else {
    // Same token — execution server hasn't been logged in again yet; keep waiting
    isRecreatingTicker = false;
    setTimeout(handleAuthFailure, 15000);
  }
}

async function connectTicker() {
  try {
    const session = await waitForSession();
    currentAccessToken = session.accessToken;

    ticker = new KiteTicker({
      api_key: session.apiKey,
      access_token: session.accessToken,
      reconnect: true,      // built-in auto-reconnect for network drops
      max_retry: 50,
      max_delay: 30,
    });

    ticker.on("ticks", async (ticks) => {
      if (!Array.isArray(ticks)) return;

      for (const tick of ticks) {
        if (!tick || !tick.last_price || !tick.exchange_timestamp) {
          continue;
        }

        // Handle Nifty50 index ticks separately
        const tickToken = extractTickToken(tick);
        if (tickToken === NIFTY50_TOKEN) {
          handleNifty50Tick(tick);
          continue;
        }

        const candlesToSend = handleTick(tick);

        for (const { symbol, candle } of candlesToSend) {
          console.log(`[${symbol}] Ready to send candle:`, candle);
          await sendCandleToStrategy(symbol, candle);
        }
      }
    });

    ticker.on("connect", async () => {
      console.log("Kite WebSocket connected");
      tickerConnected = true;
      isRecreatingTicker = false;
      nifty50State.subscribed = false;

      // Subscribe Nifty50 index first (always-on)
      await subscribeNifty50();
      resubscribeAll();
    });

    ticker.on("disconnect", (error) => {
      console.error("Kite WebSocket disconnected:", error && error.message ? error.message : error);
      tickerConnected = false;
      nifty50State.subscribed = false;
    });

    ticker.on("error", (error) => {
      const msg = (error && error.message) || String(error) || "";
      console.error("Kite WebSocket error:", msg);

      // Token-level failure -> auto-reconnect can't help, need fresh token
      if (msg.includes("403") || msg.toLowerCase().includes("token") || msg.toLowerCase().includes("forbidden")) {
        handleAuthFailure();
      }
    });

    ticker.on("close", (event) => {
      const code = event && event.code;
      const text = event && (event.reason || event.message);
      console.log(`Kite WebSocket closed${code ? ` (code ${code})` : ""}${text ? `: ${text}` : ""}`);
      tickerConnected = false;
      nifty50State.subscribed = false;
    });

    ticker.connect();

    if (subscribeIntervalId) {
      clearInterval(subscribeIntervalId);
    }

    subscribeIntervalId = setInterval(() => {
      subscribeToSymbols();
    }, 1000);
  } catch (error) {
    console.error("Ticker connect failed:", error.message || error);
    console.log("Retrying in 5 seconds...");
    setTimeout(connectTicker, 5000);
  }
}

async function run() {
  try {
    await buildSymbolTokenMaps();
    await connectTicker();
  } catch (error) {
    console.error("Build candle failed:");
    console.error(error);
  }
}

run();
