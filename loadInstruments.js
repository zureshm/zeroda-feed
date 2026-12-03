// loadInstruments.js
// Kite equivalent of angel-feed's loadScripMaster.js
// Fetches the public Kite instrument dumps (CSV) for NFO + BFO and converts
// each option row into the SAME wire shape the frontend already understands:
//   { symbol: "NIFTY07APR2624500CE", token: "12345678", ... }
// Wire symbols are always Angel-format: NAME + DD + MMM + YY + strike + CE|PE

const https = require("https");

const INSTRUMENT_URLS = {
  NFO: "https://api.kite.trade/instruments/NFO",
  BFO: "https://api.kite.trade/instruments/BFO",
};

const MONTH_ABBR = [
  "JAN", "FEB", "MAR", "APR", "MAY", "JUN",
  "JUL", "AUG", "SEP", "OCT", "NOV", "DEC",
];

function fetchCsv(url) {
  const TIMEOUT_MS = 30000;

  return new Promise((resolve, reject) => {
    console.log(`[Instruments] Fetching ${url} (timeout: ${TIMEOUT_MS / 1000}s)...`);
    const startTime = Date.now();
    let receivedBytes = 0;

    const req = https
      .get(url, (res) => {
        console.log(`[Instruments] Connected — HTTP ${res.statusCode}`);
        let data = "";

        res.on("data", (chunk) => {
          data += chunk;
          receivedBytes += chunk.length;
        });

        res.on("end", () => {
          const elapsed = ((Date.now() - startTime) / 1000).toFixed(1);
          console.log(`[Instruments] Download complete — ${(receivedBytes / (1024 * 1024)).toFixed(1)} MB in ${elapsed}s`);
          resolve(data);
        });
      })
      .on("error", (error) => {
        const elapsed = ((Date.now() - startTime) / 1000).toFixed(1);
        console.error(`[Instruments] Fetch failed after ${elapsed}s:`, error.message);
        reject(error);
      });

    req.setTimeout(TIMEOUT_MS, () => {
      const elapsed = ((Date.now() - startTime) / 1000).toFixed(1);
      console.error(`[Instruments] TIMEOUT after ${elapsed}s. Aborting.`);
      req.destroy();
      reject(new Error(`Instruments fetch timed out after ${TIMEOUT_MS / 1000}s`));
    });
  });
}

// Parse Kite instruments CSV into typed rows
// Columns: instrument_token,exchange_token,tradingsymbol,name,last_price,
//          expiry,strike,tick_size,lot_size,instrument_type,segment,exchange
function parseInstrumentsCsv(csv, exchange) {
  const lines = csv.split("\n");
  if (lines.length < 2) return [];

  const headers = lines[0].split(",").map((h) => h.trim());
  const idx = {
    token: headers.indexOf("instrument_token"),
    tradingsymbol: headers.indexOf("tradingsymbol"),
    name: headers.indexOf("name"),
    expiry: headers.indexOf("expiry"),
    strike: headers.indexOf("strike"),
    type: headers.indexOf("instrument_type"),
  };

  const rows = [];
  for (let i = 1; i < lines.length; i++) {
    const line = lines[i].trim();
    if (!line) continue;

    const cols = line.split(",");
    if (cols.length < headers.length) continue;

    const clean = (v) => (v || "").replace(/"/g, "").trim();
    const expiry = clean(cols[idx.expiry]); // "YYYY-MM-DD"

    rows.push({
      token: clean(cols[idx.token]),
      tradingsymbol: clean(cols[idx.tradingsymbol]),
      name: clean(cols[idx.name]),
      expiry,
      strike: parseFloat(cols[idx.strike]),
      type: clean(cols[idx.type]),
      exchange,
    });
  }

  return rows;
}

// Build Angel-format wire symbol from instrument fields
// NIFTY07APR2624500CE — same format angel-feed's scrip master emits for NIFTY
// and that the frontend's isValidOptionSymbol regexes + zeroda-execution's
// convertSymbolFormat both accept.
function toWireSymbol(inst) {
  // expiry is "YYYY-MM-DD" — split manually to avoid timezone shifts
  const [year, month, day] = inst.expiry.split("-");
  const yy = year.slice(2);
  const mmm = MONTH_ABBR[Number(month) - 1];
  const dd = day.padStart(2, "0");
  const strike = Number.isInteger(inst.strike)
    ? String(inst.strike)
    : String(inst.strike);

  return `${inst.name}${dd}${mmm}${yy}${strike}${inst.type}`;
}

// Kite instrument dumps, all segments combined
async function loadInstruments() {
  const [nfoCsv, bfoCsv] = await Promise.all([
    fetchCsv(INSTRUMENT_URLS.NFO),
    fetchCsv(INSTRUMENT_URLS.BFO),
  ]);

  const nfoRows = parseInstrumentsCsv(nfoCsv, "NFO");
  const bfoRows = parseInstrumentsCsv(bfoCsv, "BFO");

  console.log(`[Instruments] Parsed NFO: ${nfoRows.length}, BFO: ${bfoRows.length}`);

  return [...nfoRows, ...bfoRows];
}

// Same role as angel's filterNiftyOptions:
// NIFTY index options on NFO, SENSEX index options on BFO, expiry within 35 days
function filterIndexOptions(rows) {
  const now = new Date();
  now.setHours(0, 0, 0, 0); // Start of today so expiry-day symbols are included
  const maxExpiry = new Date();
  maxExpiry.setDate(now.getDate() + 35); // 5 weeks

  return rows
    .filter((item) => {
      const isNifty = item.exchange === "NFO" && item.name === "NIFTY";
      const isSensex = item.exchange === "BFO" && item.name === "SENSEX";

      if (!(isNifty || isSensex)) return false;
      if (item.type !== "CE" && item.type !== "PE") return false;
      if (!item.expiry) return false;

      try {
        const expiryDate = new Date(item.expiry + "T00:00:00");
        return expiryDate >= now && expiryDate <= maxExpiry;
      } catch {
        return false;
      }
    })
    .map((item) => ({
      ...item,
      symbol: toWireSymbol(item), // wire symbol the frontend sees
    }));
}

module.exports = {
  loadInstruments,
  filterIndexOptions,
};
