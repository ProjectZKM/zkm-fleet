// The explorer's page: reads /api/v1 and draws it. Every value from the API goes in as text
// (textContent), never as markup.
"use strict";

// zkm.io's amber and white, each a different lightness so neighbouring pie slices stay apart.
const COLORS = ["#ffa800", "#ffffff", "#8a5b00", "#ffd98a", "#707070", "#c47f00"];
const REFRESH_MS = 15000;
const TREND_DAYS = 7;
let timer = null;
let view = { state: "", prover: "", program: "", cursors: [], days: 1 };

function el(tag, attrs, ...children) {
  const e = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (v === null || v === undefined || v === false) continue;
    if (k === "class") e.className = v;
    else if (k.startsWith("on")) e.addEventListener(k.slice(2), v);
    else e.setAttribute(k, v === true ? "" : String(v));
  }
  for (const c of children.flat()) {
    if (c === null || c === undefined || c === false) continue;
    e.append(c instanceof Node ? c : document.createTextNode(String(c)));
  }
  return e;
}

function day(ms) { return new Date(ms).toLocaleDateString("en-US", { month: "short", day: "numeric", timeZone: "UTC" }); }

async function api(path) {
  const r = await fetch("/api/v1/" + path, { headers: { accept: "application/json" } });
  if (r.status === 404) return null;
  if (!r.ok) throw new Error("the explorer cannot answer now (" + r.status + ")");
  return r.json();
}

const fmt = new Intl.NumberFormat("en-US");
function count(n) { return n === null || n === undefined ? "—" : fmt.format(n); }
function big(n) {
  if (n === null || n === undefined) return "—";
  const units = [[1e15, "P"], [1e12, "T"], [1e9, "B"], [1e6, "M"], [1e3, "K"]];
  for (const [v, u] of units) if (n >= v) return (n / v).toFixed(n / v >= 100 ? 0 : 1) + " " + u;
  return String(n);
}
function duration(ms) {
  if (ms === null || ms === undefined) return "—";
  const s = Math.round(ms / 1000);
  if (s < 60) return s + " s";
  const m = Math.floor(s / 60);
  if (m < 60) return m + " m " + String(s % 60).padStart(2, "0") + " s";
  return Math.floor(m / 60) + " h " + String(m % 60).padStart(2, "0") + " m";
}
function ago(ms) {
  const s = Math.max(0, Math.round((Date.now() - ms) / 1000));
  if (s < 60) return s + " s ago";
  if (s < 3600) return Math.floor(s / 60) + " m ago";
  if (s < 86400) return Math.floor(s / 3600) + " h ago";
  return Math.floor(s / 86400) + " d ago";
}
function when(ms) { return ms ? new Date(ms).toISOString().replace("T", " ").slice(0, 19) + " UTC" : "—"; }
function short(id, n) { return id && id.length > 2 * n + 1 ? id.slice(0, n) + "…" + id.slice(-n) : (id || "—"); }
function chip(state) { return el("span", { class: "chip st-" + state }, state[0].toUpperCase() + state.slice(1)); }
function card(k, v, s) { return el("div", { class: "card" }, el("div", { class: "k" }, k), el("div", { class: "v" }, v), s ? el("div", { class: "s" }, s) : null); }
// Draws `nodes` as the page: an array among them is drawn as its elements, and null or
// false as nothing (replaceChildren would draw either as text).
function show(...nodes) { document.getElementById("main").replaceChildren(...nodes.flat().filter(n => n !== null && n !== undefined && n !== false)); }
function failed(e) { show(el("p", { class: "error" }, e.message)); }

function nav(route) {
  for (const a of document.querySelectorAll("nav.main a")) a.classList.toggle("on", a.dataset.route === route);
}

async function titled() {
  const s = await api("summary");
  if (s && s.title) {
    document.title = s.title;
    document.querySelector(".brand").setAttribute("aria-label", s.title);
  }
  return s;
}

// A drop-down of [value, label] options, `value` chosen; `pick` gets the one picked.
const choice = (label, options, value, pick) => el("label", { class: "choice" }, el("span", {}, label),
  el("select", { onchange: e => pick(e.target.value) }, options.map(([k, l]) => el("option", { value: k, selected: k === value }, l))));
// A program is a name its app reports, or the digest of an ELF Fleet proves.
const programName = p => /^[0-9a-f]{64}$/.test(p) ? short(p, 6) : p;
const proverLink = name => el("a", { href: "#/provers/" + encodeURIComponent(name) }, name);
const jobLink = (id, n) => el("a", { href: "#/jobs/" + encodeURIComponent(id) }, short(id, n));
function rate(r) { return r === null || r === undefined ? "—" : (100 * r).toFixed(1) + "%"; }

// The latest jobs, proofs and runs alike: of one prover when `only` names it, else of all the
// summary `s` lists (its apps and batches), with their filters, table and pager.
async function jobsPanel(s, only) {
  const prover = only || view.prover;
  // The programs of the chosen prover, or of every app; a batch has none.
  const programs = [...new Set(s.apps.filter(a => !prover || a.label === prover).flatMap(a => a.programs))].sort();
  const program = programs.includes(view.program) ? view.program : "";
  const page = await api("jobs?" + new URLSearchParams({ state: view.state, prover, program, before: view.cursors.at(-1) || "" }));
  const states = [["", "All"], ["running", "Running"], ["queued", "Queued"], ["succeeded", "Succeeded"], ["failed", "Failed"], ["cancelled", "Cancelled"]];
  const pick = change => { view = { ...view, ...change, cursors: [] }; route(); };
  const filters = el("div", { class: "filters" },
    el("h2", {}, only ? "Jobs" : "Latest jobs"), el("span", { class: "sep" }),
    choice("Status", states, view.state, v => pick({ state: v })),
    only ? null : choice("Prover", [["", "All"], ...[...s.apps, ...s.batches].map(p => [p.label, p.label])], view.prover,
      v => pick({ prover: v, program: "" })),
    programs.length ? choice("Program", [["", "All"], ...programs.map(p => [p, programName(p)])], program, v => pick({ program: v })) : null);
  // A proof shows its program, kind and cycles.
  const proof = j => j.type === "proof";
  const rows = page.jobs.map(j => el("tr", {},
    el("td", {}, chip(j.state)),
    el("td", { class: "mono" }, jobLink(j.id, 6)),
    el("td", {}, proverLink(j.prover)),
    el("td", { class: "mono", title: j.program || "" }, proof(j) ? programName(j.program) : "—"),
    el("td", {}, proof(j) ? j.kind : "batch run"),
    el("td", { class: "num" }, proof(j) ? big(j.cycles) : "—"),
    el("td", { class: "num" }, duration(proof(j) ? j.prove_ms : j.run_ms)),
    el("td", { class: "num", title: when(j.created_ms) }, j.created_ms ? ago(j.created_ms) : "—")));
  const table = el("div", { class: "scroll" }, el("table", {},
    el("thead", {}, el("tr", {}, ["Status", "Job", "Prover", "Program", "Kind"].map(h => el("th", { scope: "col" }, h)),
      ["Cycles", "Time", "Created"].map(h => el("th", { scope: "col", class: "num" }, h)))),
    el("tbody", {}, rows.length ? rows : el("tr", {}, el("td", { class: "empty", colspan: 8 }, "No jobs yet.")))));
  const pager = el("div", { class: "pager" },
    el("span", {}, view.cursors.length ? "Page " + (view.cursors.length + 1) : "Newest first"),
    el("button", { type: "button", class: "pill", disabled: !view.cursors.length, onclick: () => { view.cursors.pop(); route(); } }, "Newer"),
    el("button", { type: "button", class: "pill", disabled: !page.next, onclick: () => { view.cursors.push(page.next); route(); } }, "Older"));
  return [el("section", { class: "filters-wrap" }, filters), table, pager];
}

// The home page: totals, proofs by prover with their trend, and the latest jobs.
async function home() {
  nav("jobs");
  const [s, d] = await Promise.all([titled(), api("daily?days=" + TREND_DAYS)]);
  const jobs = await jobsPanel(s);
  const span = n => n === 1 ? "24 hours" : n + " days (UTC)";
  const colors = Object.fromEntries(d.apps.map((a, i) => [a, COLORS[i % COLORS.length]]));
  // The last 24 hours come from the summary; longer periods are whole UTC days, today's included.
  const period = d.days.slice(-view.days);
  const counts = view.days > 1 ? d.apps.map(a => [a, period.reduce((n, x) => n + x.apps[a].proofs, 0)])
    : s.apps.map(a => [a.label, a.proofs_24h]);
  const chart = pie(counts.map(([name, proofs]) => ({ name, proofs, color: colors[name] })), "Proofs by prover, last " + span(view.days));
  show(
    el("div", { class: "head" }, el("h1", {}, "Jobs"), el("span", { class: "lede" }, "The latest proofs and batch runs of the public provers.")),
    el("div", { class: "cards" },
      card("Total proofs", count(s.proofs), "+" + count(s.proofs_24h) + " in 24 h"),
      card("Total cycles", big(s.cycles), big(s.cycles_24h) + " in 24 h"),
      card("Programs", count(s.programs), "across " + s.apps.length + " apps"),
      s.batches.length ? card("Batch runs", count(s.runs), "+" + count(s.runs_24h) + " in 24 h") : null,
      card("Provers online", count(s.provers_online) + " / " + count(s.provers))),
    el("section", { class: "panel", "aria-label": "Proofs by prover" },
      el("div", { class: "filters" }, el("h2", {}, "Proofs by prover"),
        choice("Period", [1, 3, 7].map(n => [String(n), "Last " + span(n)]), String(view.days),
          v => { view.days = Number(v); route(); }),
        view.days > 1 ? el("span", { class: "legend" }, day(period[0].day_ms) + " – " + day(period.at(-1).day_ms)) : null),
      el("div", { class: "pie-row" }, chart, trend(d, colors))),
    jobs);
}

// A pie of each prover's proofs, with a legend; hovering or tapping a slice shows its
// prover and count. Values go in as text, the slices as SVG paths.
function pie(provers, title) {
  const NS = "http://www.w3.org/2000/svg";
  const svgEl = (tag, attrs) => { const e = document.createElementNS(NS, tag); for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, v); return e; };
  const total = provers.reduce((n, p) => n + p.proofs, 0);
  const shown = provers.filter(p => p.proofs > 0);
  const share = p => (100 * p.proofs / total).toFixed(p.proofs * 1000 < total ? 2 : 1) + "%";
  const label = p => p.name + ": " + count(p.proofs) + " proofs (" + share(p) + ")";
  const tip = el("div", { class: "tip", role: "status" });
  const svg = svgEl("svg", { viewBox: "-1 -1 2 2", class: "pie", role: "img",
    "aria-label": title + ": " + (shown.map(label).join("; ") || "none") });
  let at = -Math.PI / 2;
  for (const p of shown) {
    const turn = 2 * Math.PI * p.proofs / total;
    const slice = shown.length === 1 ? svgEl("circle", { r: 1 })
      : svgEl("path", { d: `M0 0L${Math.cos(at)} ${Math.sin(at)}A1 1 0 ${turn > Math.PI ? 1 : 0} 1 ${Math.cos(at + turn)} ${Math.sin(at + turn)}Z` });
    at += turn;
    slice.setAttribute("fill", p.color);
    slice.append(svgEl("title", {}));
    slice.firstChild.textContent = label(p);
    hover(slice, tip, () => [p.name, count(p.proofs) + " proofs · " + share(p)]);
    svg.append(slice);
  }
  if (!shown.length) svg.append(svgEl("circle", { r: 1, class: "empty" }));
  const legend = el("ul", { class: "pie-legend" }, provers.map(p => {
    const sw = el("i", { class: "sw" }); sw.style.background = p.color;
    return el("li", {}, sw, el("span", {}, p.name), el("span", { class: "num" }, count(p.proofs)));
  }));
  return el("div", { class: "pie-wrap" }, el("div", { class: "pie-box" }, svg, tip), legend);
}

// Shows `tip` beside the cursor while it is on `target` (or after a tap), with the title and
// line `text()` gives: right of the cursor in the box's left half, left of it in its right half.
function hover(target, tip, text) {
  const point = ev => {
    const [title, line] = text();
    tip.replaceChildren(el("b", {}, title), el("span", {}, line));
    const box = tip.parentElement.getBoundingClientRect(), x = ev.clientX - box.left;
    tip.style.left = (x < box.width / 2 ? x + 14 : x - 14) + "px";
    tip.style.top = (ev.clientY - box.top + 14) + "px";
    tip.style.transform = x < box.width / 2 ? "" : "translateX(-100%)";
    tip.classList.add("on");
  };
  target.addEventListener("pointermove", point);
  target.addEventListener("pointerdown", point);
  target.addEventListener("pointerleave", () => tip.classList.remove("on"));
}

// Each UTC day's proofs of `d` (the daily totals) as a column stacked by prover, in the pie's
// colors; hovering or tapping a segment shows its prover, day and count.
function trend(d, colors) {
  const tip = el("div", { class: "tip", role: "status" });
  const total = x => d.apps.reduce((n, a) => n + x.apps[a].proofs, 0);
  const most = Math.max(1, ...d.days.map(total));
  // The tallest column takes 85% of the height, leaving room for its total above it.
  const cols = el("div", { class: "trend-cols" }, d.days.map(x => {
    const col = el("div", { class: "trend-col" });
    const sum = el("span", { class: "trend-total" }, count(total(x)));
    sum.style.bottom = "calc(" + (85 * total(x) / most) + "% + 4px)";
    col.append(sum);
    for (const a of d.apps) {
      const p = x.apps[a].proofs;
      if (!p) continue;
      const seg = el("i");
      seg.style.height = (85 * p / most) + "%";
      seg.style.background = colors[a];
      hover(seg, tip, () => [a, day(x.day_ms) + ": " + count(p) + " proofs of " + count(total(x))]);
      col.append(seg);
    }
    return col;
  }));
  const label = "Proofs per day, last " + d.days.length + " days (UTC): "
    + d.days.map(x => day(x.day_ms) + " " + count(total(x))).join(", ");
  const dayOf = ms => new Date(ms).getUTCDate();
  return el("figure", { class: "trend" },
    el("figcaption", {}, "Per day, " + day(d.days[0].day_ms) + " – " + day(d.days.at(-1).day_ms) + " (UTC)"),
    el("div", { class: "trend-box", role: "img", "aria-label": label }, cols, tip),
    el("div", { class: "trend-days" }, d.days.map(x => el("span", {}, dayOf(x.day_ms)))));
}

// What a prover did: an app proves, a batch runs. `cycles` for an app, GPU hours for a batch.
function work(x) { return x.kind === "batch" ? count(x.gpu_hours) + " GPU h" : big(x.cycles); }

// The provers: each listed app and batch, what it runs now and what it did in all.
async function provers() {
  nav("provers");
  const [s, p] = await Promise.all([titled(), api("provers")]);
  const rows = p.provers.map(x => el("tr", {},
    el("th", { scope: "row" }, proverLink(x.name)),
    el("td", {}, x.kind === "batch" ? "Batch" : "App"),
    el("td", {}, chip(x.status)),
    el("td", {}, x.ziren || "—"),
    el("td", { class: "num" }, count(x.replicas)),
    el("td", { class: "num" }, count(x.done)),
    el("td", { class: "num" }, count(x.done_24h)),
    el("td", { class: "num" }, work(x)),
    el("td", { class: "num" }, rate(x.success_rate)),
    el("td", { class: "num" }, duration(x.mean_ms))));
  show(
    el("div", { class: "head" }, el("h1", {}, "Provers"), el("span", { class: "lede" }, "The public apps and batches: what each runs now, and what it has done.")),
    el("div", { class: "cards" },
      card("Provers online", count(s.provers_online) + " / " + count(s.provers)),
      card("Proofs in 24 h", count(s.proofs_24h)),
      card("Batch runs in 24 h", count(s.runs_24h))),
    el("div", { class: "scroll" }, el("table", {},
      el("thead", {}, el("tr", {}, ["Prover", "Kind", "Status", "Ziren"].map(h => el("th", { scope: "col" }, h)),
        ["Replicas", "Done", "Done, 24 h", "Work", "Success", "Mean time"].map(h => el("th", { scope: "col", class: "num" }, h)))),
      el("tbody", {}, rows.length ? rows : el("tr", {}, el("td", { class: "empty", colspan: 10 }, "No provers yet."))))),
    el("p", { class: "note" }, "A prover is a public app or batch; done counts its proofs or its succeeded runs. Replicas are what it runs now, and a batch's replicas are its running runs. Ziren is the release its replicas prove with, as they report it; an app that proves outside Fleet's proof jobs, and a batch, report none. Machines are never shown."));
}

// One prover: its cards and its jobs.
async function prover(name) {
  nav("provers");
  const [s, p] = await Promise.all([titled(), api("provers")]);
  const x = p.provers.find(v => v.name === name);
  const crumb = el("nav", { "aria-label": "Breadcrumb", class: "crumb" }, el("a", { href: "#/provers" }, "Provers"), " / ", name);
  if (!x) return show(crumb, el("p", { class: "empty" }, "No such prover."));
  const jobs = await jobsPanel(s, name);
  show(crumb,
    el("div", { class: "head" }, el("h1", {}, x.name), chip(x.status), el("span", { class: "lede" }, x.kind === "batch" ? "Batch" : "App")),
    el("div", { class: "cards" },
      card(x.kind === "batch" ? "Running runs" : "Replicas", count(x.replicas)),
      x.kind === "batch" ? null : card("Ziren", x.ziren || "—"),
      card(x.kind === "batch" ? "Succeeded runs" : "Proofs", count(x.done), "+" + count(x.done_24h) + " in 24 h"),
      card("Success rate", rate(x.success_rate), count(x.failed) + " failed"),
      card(x.kind === "batch" ? "GPU hours" : "Cycles", work(x), "mean time " + duration(x.mean_ms))),
    jobs);
}

// One job: a proof or a batch run.
async function job(id) {
  nav("jobs");
  await titled();
  const j = await api("jobs/" + encodeURIComponent(id));
  const crumb = el("nav", { "aria-label": "Breadcrumb", class: "crumb" }, el("a", { href: "#/" }, "Jobs"), " / ", short(id, 6));
  if (!j) return show(crumb, el("p", { class: "empty" }, "No such job among the public provers."));
  const field = (k, v, mono) => el("div", {}, el("div", { class: "k" }, k), el("div", { class: "v" + (mono ? " mono" : "") }, v));
  const proof = j.type === "proof";
  const waited = j.started_ms ? j.started_ms - j.created_ms : null;
  show(crumb,
    el("div", { class: "head" }, el("h1", { class: "mono" }, short(j.id, 12)), chip(j.state)),
    el("section", { class: "panel" }, el("h2", {}, "Timeline"),
      el("div", { class: "steps" },
        field(proof ? "Requested" : "Submitted", when(j.created_ms), true),
        field("Waited", duration(waited), true),
        field("Started", when(j.started_ms), true),
        field(proof ? "Proved in" : "Ran for", duration(proof ? j.prove_ms : j.run_ms), true),
        field(j.state === "failed" ? "Failed" : "Finished", when(j.finished_ms), true))),
    el("section", { class: "panel" }, el("h2", {}, "Details"),
      el("div", { class: "fields" },
        field(proof ? "Proof ID" : "Run", j.id, true),
        field("Prover", proverLink(j.prover)),
        proof ? field("Program", j.program || "—", true) : null,
        field("Kind", proof ? j.kind : "batch run"),
        proof ? field("Cycles", count(j.cycles), true) : null,
        proof && !j.reported ? field("Attempts", count(j.attempts), true) : null,
        j.ziren ? field("Ziren", j.ziren, true) : null,
        // Fleet never ran or verified a reported proof.
        j.reported ? field("Source", "Reported by its app") : null,
        j.failure ? field("Failure", j.failure) : null)));
}

async function route() {
  clearTimeout(timer);
  const hash = location.hash.replace(/^#/, "") || "/";
  try {
    if (hash === "/provers") await provers();
    else if (hash.startsWith("/provers/")) await prover(decodeURIComponent(hash.slice(9)));
    else if (hash.startsWith("/jobs/")) await job(decodeURIComponent(hash.slice(6)));
    else await home();
  } catch (e) {
    failed(e);
  }
  // Refresh the newest pages only: an older page stays as it was read.
  if (!view.cursors.length) timer = setTimeout(route, REFRESH_MS);
}

document.addEventListener("DOMContentLoaded", () => {
  document.getElementById("search").addEventListener("submit", ev => {
    ev.preventDefault();
    const q = document.getElementById("q").value.trim();
    if (q) location.hash = "#/jobs/" + encodeURIComponent(q);
  });
  window.addEventListener("hashchange", () => { view = { ...view, cursors: [] }; route(); });
  route();
});
