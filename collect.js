// Collects Deriv accumulator "run" history and appends it to data/runs/*.txt
// One run = how many ticks the price stayed inside the barrier before a knock-out.
const fs = require("fs"), path = require("path");

const WS_URL = "wss://api.derivws.com/trading/v1/options/ws/public";
const GRS = [0.01, 0.02, 0.03, 0.04, 0.05];
const DIR = path.join("data", "runs");
const FALLBACK = [
  ["R_10","Volatility 10"],["R_25","Volatility 25"],["R_50","Volatility 50"],["R_75","Volatility 75"],["R_100","Volatility 100"],
  ["1HZ10V","Volatility 10 (1s)"],["1HZ25V","Volatility 25 (1s)"],["1HZ50V","Volatility 50 (1s)"],["1HZ75V","Volatility 75 (1s)"],["1HZ100V","Volatility 100 (1s)"],
  ["BOOM300N","Boom 300"],["BOOM500","Boom 500"],["BOOM1000","Boom 1000"],["CRASH300N","Crash 300"],["CRASH500","Crash 500"],["CRASH1000","Crash 1000"]
];

const cellFile = (sym, g) => path.join(DIR, sym + "_" + g + ".txt");
function readCell(file){
  if (!fs.existsSync(file)) return [];
  return fs.readFileSync(file, "utf8").split("\n").filter(Boolean).map(x => x === "GAP" ? null : Number(x));
}
/* raw = Deriv's list: [live run so far, newest finished run, older, ...]. Returns only the runs not stored yet. */
function mergeRuns(stored, raw){
  const rc = raw.slice(1).reverse();                  // finished runs, oldest to newest
  if (!rc.length) return {add:[], gap:false};
  if (!stored.length) return {add:rc, gap:false, first:true};
  const tail = [];
  for (let i = stored.length - 1; i >= 0 && tail.length < 12; i--){ if (stored[i] === null) break; tail.unshift(stored[i]); }
  if (tail.length >= 4){
    for (let p = 0; p + tail.length <= rc.length; p++){
      let ok = true;
      for (let j = 0; j < tail.length; j++) if (rc[p + j] !== tail[j]){ ok = false; break; }
      if (ok) return {add:rc.slice(p + tail.length), gap:false};
    }
  }
  return {add:[null].concat(rc), gap:true};          // no overlap: runs were missed between two visits, mark the hole
}
function appendCell(file, add){
  if (!add.length) return;
  fs.mkdirSync(path.dirname(file), {recursive:true});
  fs.appendFileSync(file, add.map(v => v === null ? "GAP" : v).join("\n") + "\n");
}

function collectOnce(WebSocket){
  return new Promise(resolve => {
    const out = {}, errors = {};
    let symList = [];
    const finish = () => resolve({out, errors, symList});
    const ws0 = new WebSocket(WS_URL);
    let done0 = false;
    const go = list => {
      if (done0) return; done0 = true; try { ws0.close(); } catch(_){}
      symList = list;
      let open = GRS.length;
      const hardStop = setTimeout(finish, 120000);
      GRS.forEach(g => {
        const ws = new WebSocket(WS_URL), want = list.length; let got = 0, closed = false;
        const close = () => { if (closed) return; closed = true; clearTimeout(t); try { ws.close(); } catch(_){} if (--open === 0){ clearTimeout(hardStop); finish(); } };
        const t = setTimeout(close, 90000);
        ws.on("open", () => list.forEach(([sym], i) => setTimeout(() => {
          try { ws.send(JSON.stringify({proposal:1, subscribe:1, amount:10, basis:"stake", contract_type:"ACCU", currency:"USD", underlying_symbol:sym, growth_rate:g, passthrough:{k:sym + "|" + g}, req_id:i + 10})); } catch(_){}
        }, i * 130)));
        ws.on("message", m => {
          let d; try { d = JSON.parse(m.toString()); } catch(_){ return; }
          const k = d.echo_req && d.echo_req.passthrough && d.echo_req.passthrough.k; if (!k) return;
          if (d.error){ if (!(k in out) && !(k in errors)){ errors[k] = d.error.message || "error"; got++; } }
          else if (d.proposal && d.proposal.contract_details && Array.isArray(d.proposal.contract_details.ticks_stayed_in) && !(k in out)){
            out[k] = d.proposal.contract_details.ticks_stayed_in.map(Number).filter(x => isFinite(x)); got++;
          }
          if (got >= want) close();
        });
        ws.on("error", () => {}); ws.on("close", close);
      });
    };
    const to0 = setTimeout(() => go(FALLBACK), 20000);
    ws0.on("open", () => ws0.send(JSON.stringify({active_symbols:"brief", contract_type:["ACCU"], req_id:1})));
    ws0.on("message", m => {
      let d; try { d = JSON.parse(m.toString()); } catch(_){ return; }
      if (d.msg_type === "active_symbols" || d.error){
        clearTimeout(to0);
        const list = (d.active_symbols || []).filter(x => !x.is_trading_suspended)
          .map(x => [x.underlying_symbol, String(x.underlying_symbol_name || x.underlying_symbol).replace(/\s+Index$/i, "")])
          .filter(x => /volatility|boom|crash/i.test(x[1]) || /^(R_|1HZ|BOOM|CRASH)/i.test(x[0]));
        go(list.length ? list : FALLBACK);
      }
    });
    ws0.on("error", () => { clearTimeout(to0); go(FALLBACK); });
  });
}

function saveSnapshot(out, errors){
  let newRuns = 0, cells = 0; const gaps = [], missing = [];
  Object.keys(out).forEach(k => {
    const [sym, g] = k.split("|"), file = cellFile(sym, g), stored = readCell(file), m = mergeRuns(stored, out[k]);
    appendCell(file, m.add); newRuns += m.add.filter(v => v !== null).length; cells++;
    if (m.gap) gaps.push(k);
  });
  Object.keys(errors).forEach(k => missing.push(k + ": " + errors[k]));
  let total = 0;
  if (fs.existsSync(DIR)) fs.readdirSync(DIR).forEach(f => { total += fs.readFileSync(path.join(DIR, f), "utf8").split("\n").filter(x => x && x !== "GAP").length; });
  const status = {lastRun:new Date().toISOString(), cellsUpdated:cells, newRunsThisVisit:newRuns, totalRunsStored:total, gapsThisVisit:gaps, errors:missing};
  fs.mkdirSync("data", {recursive:true}); fs.writeFileSync(path.join("data", "status.json"), JSON.stringify(status, null, 2) + "\n");
  return status;
}

module.exports = {mergeRuns, readCell, appendCell, saveSnapshot, cellFile, collectOnce};

if (require.main === module){
  const WebSocket = require("ws");
  collectOnce(WebSocket).then(({out, errors, symList}) => {
    console.log("Indices found:", symList.length, "| lists received:", Object.keys(out).length, "| errors:", Object.keys(errors).length);
    if (!Object.keys(out).length){ console.error("Nothing received from Deriv."); process.exit(1); }
    console.log(JSON.stringify(saveSnapshot(out, errors), null, 2));
    process.exit(0);
  });
}
  
