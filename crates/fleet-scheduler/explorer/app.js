// The explorer's page: reads /api/v1 and draws it. Every value from the API goes in as text
// (textContent), never as markup.
"use strict";

// zkm.io's amber and white, each a different lightness so stacked bars stay apart.
const COLORS = ["#ffa800", "#ffffff", "#8a5b00", "#ffd98a", "#707070", "#c47f00"];
const REFRESH_MS = 15000;
let timer = null;
let view = { state: "", app: "", cursors: [], batch: "", runCursors: [] };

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
function day(ms) { return new Date(ms).toLocaleDateString("en-US", { month: "short", day: "numeric", timeZone: "UTC" }); }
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

// The listed batches' runs: their filters, table and pager.
function runsPanel(s, page) {
  const pill = (label, on, pick) => el("button", { type: "button", class: "pill" + (on ? " on" : ""), onclick: pick }, label);
  const filters = el("div", { class: "filters" },
    el("h2", {}, "Latest batch runs"), el("span", { class: "sep" }),
    [["", "All batches"], ...s.batches.map(b => [b.label, b.label])].map(([k, l]) =>
      pill(l, view.batch === k, () => { view = { ...view, batch: k, runCursors: [] }; route(); })));
  const rows = page.runs.map(r => el("tr", {},
    el("td", {}, chip(r.state)),
    el("td", { class: "mono" }, r.id),
    el("td", {}, r.batch),
    el("td", { class: "num" }, count(r.gpus)),
    el("td", { class: "num" }, duration(r.run_ms)),
    el("td", { class: "mono" }, r.prover || "—"),
    el("td", { class: "num", title: when(r.created_ms) }, r.created_ms ? ago(r.created_ms) : "—")));
  const table = el("div", { class: "scroll" }, el("table", {},
    el("thead", {}, el("tr", {}, ["Status", "Run", "Batch"].map(h => el("th", { scope: "col" }, h)),
      ["GPUs", "Run time"].map(h => el("th", { scope: "col", class: "num" }, h)),
      el("th", { scope: "col" }, "Prover"), el("th", { scope: "col", class: "num" }, "Submitted"))),
    el("tbody", {}, rows.length ? rows : el("tr", {}, el("td", { class: "empty", colspan: 7 }, "No runs yet.")))));
  const pager = el("div", { class: "pager" },
    el("span", {}, view.runCursors.length ? "Page " + (view.runCursors.length + 1) : "Newest first"),
    el("button", { type: "button", class: "pill", disabled: !view.runCursors.length, onclick: () => { view.runCursors.pop(); route(); } }, "Newer"),
    el("button", { type: "button", class: "pill", disabled: !page.next, onclick: () => { view.runCursors.push(page.next); route(); } }, "Older"));
  return [el("section", { class: "filters-wrap" }, filters), table, pager];
}

// The home page: totals, proofs by day, the latest proofs and the latest batch runs.
async function home() {
  nav("proofs");
  const [s, d, page] = await Promise.all([
    titled(), api("daily?days=14"),
    api("proofs?" + new URLSearchParams({ state: view.state, app: view.app, before: view.cursors.at(-1) || "" })),
  ]);
  const runs = s.batches.length ? await api("runs?" + new URLSearchParams({ batch: view.batch, before: view.runCursors.at(-1) || "" })) : null;
  const colors = Object.fromEntries(d.apps.map((a, i) => [a, COLORS[i % COLORS.length]]));
  const most = Math.max(1, ...d.days.map(x => Object.values(x.apps).reduce((n, a) => n + a.proofs, 0)));
  const chart = el("div", { class: "chart", role: "img", "aria-label": "Proofs per day, last 14 days, by app" },
    d.days.map(x => {
      const col = el("div", { class: "col", title: day(x.day_ms) });
      for (const a of d.apps) {
        const p = x.apps[a].proofs;
        if (!p) continue;
        const bar = el("div", { title: a + ": " + count(p) });
        bar.style.height = (100 * p / most) + "%";
        bar.style.background = colors[a];
        col.append(bar);
      }
      return col;
    }));
  const pill = (label, on, pick) => el("button", { type: "button", class: "pill" + (on ? " on" : ""), onclick: pick }, label);
  const states = [["", "All"], ["proving", "Proving"], ["queued", "Queued"], ["proven", "Proven"], ["failed", "Failed"]];
  const filters = el("div", { class: "filters" },
    el("h2", {}, "Latest proofs"), el("span", { class: "sep" }),
    states.map(([k, l]) => pill(l, view.state === k, () => { view = { ...view, state: k, cursors: [] }; route(); })),
    el("span", { class: "sep" }),
    [["", "All apps"], ...d.apps.map(a => [a, a])].map(([k, l]) => pill(l, view.app === k, () => { view = { ...view, app: k, cursors: [] }; route(); })));
  const rows = page.proofs.map(p => el("tr", {},
    el("td", {}, chip(p.state)),
    el("td", { class: "mono" }, el("a", { href: "#/proofs/" + encodeURIComponent(p.id) }, short(p.id, 6))),
    el("td", {}, p.app),
    el("td", { class: "mono", title: p.program }, short(p.program, 6)),
    el("td", {}, p.kind),
    el("td", { class: "num" }, big(p.cycles)),
    el("td", { class: "num" }, duration(p.prove_ms)),
    el("td", { class: "mono" }, p.prover || "—"),
    el("td", { class: "num", title: when(p.created_ms) }, ago(p.created_ms))));
  const table = el("div", { class: "scroll" }, el("table", {},
    el("thead", {}, el("tr", {}, ["Status", "Proof", "App", "Program", "Kind"].map(h => el("th", { scope: "col" }, h)),
      ["Cycles", "Prove time"].map(h => el("th", { scope: "col", class: "num" }, h)),
      el("th", { scope: "col" }, "Prover"), el("th", { scope: "col", class: "num" }, "Created"))),
    el("tbody", {}, rows.length ? rows : el("tr", {}, el("td", { class: "empty", colspan: 9 }, "No proofs yet.")))));
  const pager = el("div", { class: "pager" },
    el("span", {}, view.cursors.length ? "Page " + (view.cursors.length + 1) : "Newest first"),
    el("button", { type: "button", class: "pill", disabled: !view.cursors.length, onclick: () => { view.cursors.pop(); route(); } }, "Newer"),
    el("button", { type: "button", class: "pill", disabled: !page.next, onclick: () => { view.cursors.push(page.next); route(); } }, "Older"));
  show(
    el("div", { class: "head" }, el("h1", {}, "Proofs"), el("span", { class: "lede" }, "The latest proofs of the public apps.")),
    el("div", { class: "cards" },
      card("Total proofs", count(s.proofs), "+" + count(s.proofs_24h) + " in 24 h"),
      card("Total cycles", big(s.cycles), big(s.cycles_24h) + " in 24 h"),
      card("Programs", count(s.programs), "across " + s.apps.length + " apps"),
      s.batches.length ? card("Batch runs", count(s.runs), "+" + count(s.runs_24h) + " in 24 h") : null,
      card("Provers online", count(s.provers_online) + " / " + count(s.provers), count(s.gpus_online) + " GPUs")),
    el("section", { class: "panel", "aria-label": "Proofs per day" },
      el("div", { class: "filters" }, el("h2", {}, "Proofs per day, last 14 days"),
        el("div", { class: "legend" }, d.apps.map(a => { const sw = el("i", { class: "sw" }); sw.style.background = colors[a]; return el("span", {}, sw, a); }))),
      chart,
      el("div", { class: "axis" }, el("span", {}, day(d.days[0].day_ms)), el("span", {}, day(d.days.at(-1).day_ms)))),
    el("section", { class: "filters-wrap" }, filters), table, pager,
    runs ? runsPanel(s, runs) : null);
}

async function provers() {
  nav("provers");
  const [s, p] = await Promise.all([titled(), api("provers")]);
  const rows = p.provers.map(x => el("tr", {},
    el("th", { scope: "row", class: "mono" }, x.name),
    el("td", {}, chip(x.status)),
    el("td", { class: "num" }, count(x.gpus)),
    el("td", {}, x.apps.join(", ") || "—"),
    el("td", { class: "num" }, count(x.proofs)),
    el("td", { class: "num" }, big(x.cycles)),
    el("td", { class: "num" }, x.success_rate === null ? "—" : (100 * x.success_rate).toFixed(1) + "%"),
    el("td", { class: "num" }, duration(x.mean_prove_ms)),
    el("td", { class: "num" }, count(x.runs))));
  show(
    el("div", { class: "head" }, el("h1", {}, "Provers"), el("span", { class: "lede" }, "The machines proving for the public apps and batches, last 24 hours.")),
    el("div", { class: "cards" },
      card("Provers online", count(s.provers_online) + " / " + count(s.provers)),
      card("GPUs online", count(s.gpus_online)),
      card("Proofs in 24 h", count(s.proofs_24h)),
      card("Success rate, 24 h", s.proofs_24h + s.failed_24h ? (100 * s.proofs_24h / (s.proofs_24h + s.failed_24h)).toFixed(1) + "%" : "—")),
    el("div", { class: "scroll" }, el("table", {},
      el("thead", {}, el("tr", {}, el("th", { scope: "col" }, "Prover"), el("th", { scope: "col" }, "Status"),
        el("th", { scope: "col", class: "num" }, "GPUs"), el("th", { scope: "col" }, "Apps"),
        ["Proofs", "Cycles", "Success", "Mean prove time", "Batch runs"].map(h => el("th", { scope: "col", class: "num" }, h)))),
      el("tbody", {}, rows.length ? rows : el("tr", {}, el("td", { class: "empty", colspan: 9 }, "No provers yet."))))),
    el("p", { class: "note" }, "Each prover is shown by a public name or a pseudonym, never by its machine's name or address."));
}

async function proof(id) {
  nav("proofs");
  await titled();
  const p = await api("proofs/" + encodeURIComponent(id));
  if (!p) return show(el("p", {}, el("a", { href: "#/" }, "Proofs"), " / ", id), el("p", { class: "empty" }, "No such proof among the public apps."));
  const field = (k, v, mono) => el("div", {}, el("div", { class: "k" }, k), el("div", { class: "v" + (mono ? " mono" : "") }, v));
  const waited = p.started_ms ? p.started_ms - p.created_ms : null;
  show(
    el("nav", { "aria-label": "Breadcrumb", class: "crumb" }, el("a", { href: "#/" }, "Proofs"), " / ", short(p.id, 6)),
    el("div", { class: "head" }, el("h1", { class: "mono" }, short(p.id, 12)), chip(p.state)),
    el("section", { class: "panel" }, el("h2", {}, "Timeline"),
      el("div", { class: "steps" },
        field("Requested", when(p.created_ms), true),
        field("Waited", duration(waited), true),
        field("Proving started", when(p.started_ms), true),
        field("Proved in", duration(p.prove_ms), true),
        field(p.state === "failed" ? "Failed" : "Finished", when(p.finished_ms), true))),
    el("section", { class: "panel" }, el("h2", {}, "Details"),
      el("div", { class: "fields" },
        field("Proof ID", p.id, true),
        field("App", p.app),
        field("Program", p.program || "—", true),
        field("Proof kind", p.kind),
        field("Cycles", count(p.cycles), true),
        field("Prover", p.prover || "—", true),
        field("Attempts", count(p.attempts), true),
        p.failure ? field("Failure", p.failure) : null)));
}

async function route() {
  clearTimeout(timer);
  const hash = location.hash.replace(/^#/, "") || "/";
  try {
    if (hash === "/provers") await provers();
    else if (hash.startsWith("/proofs/")) await proof(decodeURIComponent(hash.slice(8)));
    else await home();
  } catch (e) {
    failed(e);
  }
  // Refresh the newest pages only: an older page stays as it was read.
  if (!view.cursors.length && !view.runCursors.length) timer = setTimeout(route, REFRESH_MS);
}

document.addEventListener("DOMContentLoaded", () => {
  document.getElementById("search").addEventListener("submit", ev => {
    ev.preventDefault();
    const q = document.getElementById("q").value.trim();
    if (q) location.hash = "#/proofs/" + encodeURIComponent(q);
  });
  window.addEventListener("hashchange", () => { view = { ...view, cursors: [], runCursors: [] }; route(); });
  route();
});
