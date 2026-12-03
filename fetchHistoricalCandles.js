// fetchHistoricalCandles.js
// Kite equivalent of angel-feed's fetchHistoricalCandles.js
// Same return contract so build-candle.js retry/backoff logic drops in:
//   success -> [{ time: "YYYY-MM-DD HH:mm", open, high, low, close, volume }, ...]
//   failure -> { rateLimitError: true } | { authError: true } | { invalidToken: true } | []

const { kiteRequest } = require("./kiteSession");

// "2026-12-03T09:15:00+0530" -> "2026-12-03 09:15"
function fmtMinute(isoString) {
  const date = new Date(isoString);

  const year = date.getFullYear();
  const month = String(date.getMonth() + 1).padStart(2, "0");
  const day = String(date.getDate()).padStart(2, "0");
  const hours = String(date.getHours()).padStart(2, "0");
  const minutes = String(date.getMinutes()).padStart(2, "0");

  return `${year}-${month}-${day} ${hours}:${minutes}`;
}

// fromDate / toDate: "YYYY-MM-DD HH:mm" (same strings build-candle.js already builds)
async function fetchHistoricalCandles({
  symbolToken,
  interval = "minute",
  fromDate,
  toDate,
}) {
  try {
    // Kite wants "yyyy-mm-dd hh:mm:ss"
    const from = `${fromDate}:00`;
    const to = `${toDate}:00`;

    const endpoint =
      `/instruments/historical/${encodeURIComponent(String(symbolToken))}/${interval}` +
      `?from=${encodeURIComponent(from)}&to=${encodeURIComponent(to)}`;

    const response = await kiteRequest(endpoint);

    const candles = response && response.data && response.data.candles;

    if (!Array.isArray(candles) || candles.length === 0) {
      console.log("No historical candles returned");
      return [];
    }

    return candles.map((item) => ({
      time: fmtMinute(item[0]),
      open: Number(item[1]),
      high: Number(item[2]),
      low: Number(item[3]),
      close: Number(item[4]),
      volume: Number(item[5]) || 0,
    }));
  } catch (error) {
    // Order matters: match Kite error_type first, message text only as fallback

    // NetworkException / 429 -> rate limit, back off
    if (
      error.errorType === "NetworkException" ||
      error.httpStatus === 429 ||
      (error.message && error.message.includes("Too many"))
    ) {
      return { rateLimitError: true };
    }

    // InputException -> bad/expired instrument token, refresh instruments
    if (error.errorType === "InputException") {
      return { invalidToken: true };
    }

    // TokenException / 403 -> session dead, re-pull from zeroda-execution
    if (error.errorType === "TokenException" || error.httpStatus === 403) {
      console.error("Historical fetch auth/token error:", error.message);
      return { authError: true };
    }

    console.error("Fetch historical candles failed:", error.message);
    return [];
  }
}

module.exports = { fetchHistoricalCandles };
