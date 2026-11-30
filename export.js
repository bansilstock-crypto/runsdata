// Builds one file with all collected runs in the format the Rule Lab and Rule Backtester can import.
const fs = require("fs"), path = require("path");
const DIR = path.join("data", "runs");
function prettyName(sym){
  let m;
  if ((m = /^R_(\d+)$/.exec(sym))) return "Volatility " + m[1];
  if ((m = /^1HZ(\d+)V$/.exec(sym))) return "Volatility " + m[1] + " (1s)";
  if ((m = /^BOOM(\d+)N?$/.exec(sym))) return "Boom " + m[1];
  if ((m = /^CRASH(\d+)N?$/.exec(sym))) return "Crash " + m[1];
  return sym;
}
const q = v => '"' + String(v).replace(/"/g, '""') + '"';
let out = "index,symbol,growth_rate,run_count,runs_oldest_to_newest\n", lists = 0, runs = 0;
if (fs.existsSync(DIR)){
  fs.readdirSync(DIR).filter(f => f.endsWith(".txt")).sort().forEach(f => {
    const m = /^(.+)_(0\.\d+)\.txt$/.exec(f); if (!m) return;
    const vals = fs.readFileSync(path.join(DIR, f), "utf8").split("\n").filter(Boolean);
    const n = vals.filter(v => v !== "GAP").length; lists++; runs += n;
    out += [q(prettyName(m[1])), q(m[1]), q(Math.round(parseFloat(m[2]) * 100) + "%"), n, q(vals.join(" "))].join(",") + "\n";
  });
}
fs.mkdirSync("out", {recursive:true}); fs.writeFileSync(path.join("out", "all_runs.csv"), out);
console.log("Exported", lists, "lists and", runs, "runs");
