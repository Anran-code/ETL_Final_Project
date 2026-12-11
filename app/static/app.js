"use strict";
const $ = (id) => document.getElementById(id);
const names = {relational: "关系型 · openGauss", spark: "Spark", graph: "图数据库"};
const statusNames = {ok: "执行成功", error: "执行失败", timeout: "查询超时"};
const coverageNames = {excluded_unknown_year: "上映年份未知", excluded_insufficient_date_precision: "上映日期精度不足", unknown_lead_status: "主演状态未知", excluded_movies_without_reviews: "无有效评论作品"};
const state = {catalog: null, config: null, query: null, last: null, engine: "relational", page: 0, token: 0, pending: false};
function node(tag, text, className) {
  const el = document.createElement(tag);
  if (text !== undefined && text !== null) el.textContent = text;
  if (className) el.className = className;
  return el;
}
function button(text, fn, className = "button quiet") {
  const el = node("button", text, className); el.type = "button"; el.addEventListener("click", fn); return el;
}
function personPicker(label, input, key) {
  const role = key === "actor_id" ? "actor" : "director";
  const box = node("details", null, "person-picker");
  box.append(node("summary", "按姓名查找标准 ID"));
  const search = node("input"); search.type = "search"; search.maxLength = 100;
  search.placeholder = role === "actor" ? "例如 Daniel Radcliffe" : "例如 Chris Columbus";
  search.setAttribute("aria-label", role === "actor" ? "搜索演员姓名" : "搜索导演姓名");
  const candidates = node("div", null, "person-candidates"); candidates.setAttribute("aria-live", "polite");
  const lookup = button("查找", async () => {
    if (search.value.trim().length < 2) { candidates.textContent = "至少输入 2 个字符"; return; }
    lookup.disabled = true; candidates.textContent = "正在检索…";
    try {
      const data = await getJSON(`/api/people?${new URLSearchParams({q: search.value.trim(), role, snapshot_id: $("snapshot-id").value.trim()})}`);
      candidates.replaceChildren();
      for (const person of data.candidates) {
        candidates.append(button(`${person.canonical_name} · ${person.person_id} · ${person.movie_count} 部作品`, () => {
          input.value = person.person_id; box.open = false;
        }, "person-candidate"));
      }
      if (!data.candidates.length) candidates.textContent = "当前快照中没有匹配人物";
      if (data.truncated) candidates.append(node("p", "仅显示前 20 项，请补充姓名后继续查找。", "parameter-help"));
    } catch (error) { candidates.textContent = error.message; }
    finally { lookup.disabled = false; }
  });
  search.addEventListener("keydown", (event) => { if (event.key === "Enter") { event.preventDefault(); lookup.click(); } });
  box.append(search, lookup, candidates); label.append(box);
}
async function getJSON(url, options) {
  const response = await fetch(url, options);
  const data = await response.json();
  if (!response.ok) throw new Error(data.error?.message || "服务请求失败，请稍后重试");
  return data;
}
function nav() {
  const top = $("query-nav").scrollTop, left = $("query-nav").scrollLeft;
  const filter = $("query-search").value.trim().toLowerCase();
  const groups = new Map();
  for (const q of state.catalog.queries) {
    if (!`${q.query_id} ${q.title} ${q.group}`.toLowerCase().includes(filter)) continue;
    if (!groups.has(q.group)) groups.set(q.group, []);
    groups.get(q.group).push(q);
  }
  $("query-nav").replaceChildren();
  for (const [title, queries] of groups) {
    const section = node("section", null, "nav-group"); section.append(node("h3", title));
    for (const q of queries) {
      const el = button("", () => selectQuery(q), `nav-item${state.query?.query_id === q.query_id ? " active" : ""}`);
      el.append(node("span", q.query_id, "nav-id"), node("span", q.title));
      el.setAttribute("aria-current", state.query?.query_id === q.query_id ? "true" : "false");
      section.append(el);
    }
    $("query-nav").append(section);
  }
  if (!groups.size) $("query-nav").append(node("p", "没有匹配的查询", "muted"));
  $("query-nav").scrollTop = top; $("query-nav").scrollLeft = left;
}
function selectQuery(query) {
  state.query = query; state.last = null; state.pending = false; state.page = 0; state.token++;
  $("run-query").disabled = false; $("run-query").textContent = "执行三引擎查询";
  $("query-kicker").textContent = `${query.query_id} / ${query.group}`;
  $("query-title").textContent = query.title; $("query-description").textContent = query.description;
  $("parameter-fields").replaceChildren();
  for (const [key, spec] of Object.entries(query.parameters)) {
    const field = node("div");
    const label = node("label", spec.label); label.htmlFor = `param-${key}`;
    if (spec.required && !spec.allow_empty) label.append(node("span", "*", "required"));
    const input = node("input"); input.id = `param-${key}`; input.name = key; input.autocomplete = "off";
    input.type = ["integer", "number"].includes(spec.type) ? "number" : "text";
    if (spec.type === "number") input.step = "any";
    if (spec.minimum !== undefined) input.min = String(spec.minimum);
    if (spec.maximum !== undefined) input.max = String(spec.maximum);
    input.required = spec.required && !spec.allow_empty;
    input.value = spec.default ?? "";
    input.placeholder = spec.default !== null && spec.default !== undefined ? `默认：${spec.default}` : spec.allow_empty ? "留空搜索全部标题" : spec.required ? "请输入标准 ID" : "不限";
    if (spec.type === "datetime") input.placeholder = "例如 2026-12-01（UTC）";
    label.append(input);
    if (key.endsWith("_id") && key !== "snapshot_id") label.append(node("span", "按标准 ID 筛选", "parameter-help"));
    field.append(label);
    if (["actor_id", "director_id"].includes(key)) personPicker(field, input, key);
    $("parameter-fields").append(field);
  }
  $("form-error").hidden = true; $("execution-caption").textContent = "尚未执行";
  $("comparison").textContent = "执行后显示跨引擎结果核对状态。"; $("comparison").className = "notice neutral";
  nav(); $("query-nav").querySelector(".active")?.scrollIntoView({block: "nearest", inline: "nearest"}); render();
}
function fillExample() {
  for (const [key, spec] of Object.entries(state.query.parameters)) {
    $(`param-${key}`).value = state.query.example[key] ?? spec.default ?? "";
  }
}
function renderCards() {
  $("engine-cards").replaceChildren();
  for (const config of state.config.engines) {
    const result = state.last?.results.find((r) => r.engine === config.engine);
    const card = node("article", null, `engine-card ${config.engine}${state.pending ? " loading" : ""}`);
    const heading = node("div", null, "engine-title");
    let status = result ? statusNames[result.status] : config.configured ? "已配置 · 待执行" : "未配置";
    if (result?.error?.code === "ENGINE_NOT_CONFIGURED") status = "未配置";
    if (state.pending && config.configured) status = "执行中";
    heading.append(node("span", names[config.engine]), node("span", status, "engine-status"));
    const value = result?.status === "ok" && !state.pending ? result.execution_ms.toFixed(2) : "—";
    const time = node("div", value, "engine-time"); time.append(node("small", "ms"));
    card.append(heading, time, node("p", result?.status === "ok" ? `返回 ${result.row_count} 行${result.truncated ? " · 已截断" : ""}` : config.configured ? "实际状态以本次查询为准" : "等待接入适配器", "engine-meta"));
    $("engine-cards").append(card);
  }
}
function empty(title, text) {
  const box = node("div", null, "empty-state");
  box.append(node("span", "▤", "empty-glyph"), node("strong", title), node("p", text)); return box;
}
function renderResult() {
  $("engine-tabs").replaceChildren();
  for (const key of Object.keys(names)) {
    const tab = button(key === "relational" ? "关系型" : names[key], () => { state.engine = key; state.page = 0; renderResult(); }, "tab");
    tab.id = `tab-${key}`; tab.setAttribute("role", "tab"); tab.setAttribute("aria-controls", "result-content");
    tab.setAttribute("aria-selected", String(state.engine === key)); tab.tabIndex = state.engine === key ? 0 : -1;
    tab.addEventListener("keydown", (event) => {
      if (!["ArrowLeft", "ArrowRight"].includes(event.key)) return;
      event.preventDefault(); const keys = Object.keys(names);
      state.engine = keys[(keys.indexOf(key) + (event.key === "ArrowRight" ? 1 : 2)) % 3];
      state.page = 0; renderResult(); $(`tab-${state.engine}`).focus();
    });
    $("engine-tabs").append(tab);
  }
  const host = $("result-content"); host.replaceChildren(); host.setAttribute("aria-labelledby", `tab-${state.engine}`);
  $("download-results").disabled = !state.last;
  if (state.pending) { host.append(empty("正在执行查询", "各引擎使用相同参数、快照和返回上限。")); return; }
  if (!state.last) { host.append(empty("从一个问题开始", "在上方设置条件，再执行查询。")); return; }
  const result = state.last.results.find((r) => r.engine === state.engine);
  if (!result || result.status !== "ok") {
    const title = result?.error?.code === "ENGINE_NOT_CONFIGURED" ? "该引擎尚未配置" : "本次查询未成功";
    host.append(empty(title, result?.error?.message || "尚未请求此引擎"));
    if (result?.error) host.append(node("p", result.error.code, "hash-line")); return;
  }
  const metadata = node("div", null, "table-meta");
  metadata.append(node("span", `${state.last.query_id} · ${result.snapshot_id} · ${result.schema_version}`), node("span", `${result.row_count} 行${result.truncated ? "（返回上限截断）" : ""}`)); host.append(metadata);
  if (!result.rows.length) host.append(empty("没有符合条件的记录", "查询执行成功，可调整筛选条件后重试。"));
  else {
    const table = node("table"), head = node("thead"), header = node("tr"), body = node("tbody");
    for (const column of result.columns) { const th = node("th", column); th.scope = "col"; header.append(th); }
    head.append(header); const start = state.page * 25;
    for (const row of result.rows.slice(start, start + 25)) {
      const tr = node("tr");
      row.forEach((value, i) => {
        const text = value === null ? (result.columns[i] === "average_score" ? "无有效评论" : "未提供") : String(value);
        const td = node("td", text, value === null ? "null" : ""); td.title = text; tr.append(td);
      }); body.append(tr);
    }
    table.append(head, body); const scroll = node("div", null, "table-scroll"); scroll.tabIndex = 0; scroll.setAttribute("aria-label", "查询结果表，可横向滚动"); scroll.append(table); host.append(scroll);
    if (result.rows.length > 25) {
      const pager = node("div", null, "pager"); const total = Math.ceil(result.rows.length / 25);
      const prev = button("上一页", () => { state.page--; renderResult(); }, ""); prev.disabled = state.page === 0;
      const next = button("下一页", () => { state.page++; renderResult(); }, ""); next.disabled = state.page + 1 >= total;
      pager.append(prev, node("span", `${state.page + 1} / ${total} 页 · 已返回数据内分页`), next); host.append(pager);
    }
  }
  if (Object.keys(result.coverage).length) {
    const box = node("div", null, "coverage"); box.append(node("p", "数据覆盖信息"));
    for (const [key, value] of Object.entries(result.coverage)) box.append(node("p", `${coverageNames[key] || key}：${value}`)); host.append(box);
  }
  if (state.last.query_id === "Q20" && result.rows.length) {
    const sources = new Set(result.rows.map((r) => r[result.columns.indexOf("source_item_id")]));
    host.append(node("p", `本次返回 ${result.rows.length} 条事件明细，涉及 ${sources.size} 个不同来源页${result.truncated ? "；结果已截断，以上仅为返回范围" : ""}。`, "lineage-note"));
  }
  host.append(node("p", `源 manifest SHA-256：${result.source_manifest_sha256}`, "hash-line"));
}
function renderChart() {
  const chart = $("timing-chart"); chart.replaceChildren();
  const results = state.last?.results.filter((r) => r.status === "ok") || [];
  if (!results.length || state.pending) { chart.append(node("p", "执行成功后显示耗时。", "muted")); return; }
  if (["snapshot_mismatch", "mismatch"].includes(state.last.comparison.status)) { chart.append(node("p", "快照或结果存在差异，暂不绘制性能对比。", "error-text")); return; }
  const maximum = Math.max(0.001, ...results.map((r) => r.execution_ms));
  for (const result of results) {
    const row = node("div", null, "chart-row"), label = node("div", null, "chart-label");
    label.append(node("span", names[result.engine]), node("strong", `${result.execution_ms.toFixed(2)} ms`));
    const bar = node("progress", null, result.engine); bar.max = maximum; bar.value = result.execution_ms;
    bar.setAttribute("aria-label", `${names[result.engine]} ${result.execution_ms.toFixed(2)} 毫秒`);
    row.append(label, bar); chart.append(row);
  }
  if (results.length < 2) chart.append(node("p", "当前仅有一个成功引擎，尚不能进行跨引擎性能比较。", "muted"));
}
function render() { renderCards(); renderResult(); renderChart(); }
async function execute(event) {
  event.preventDefault(); if (!state.query || state.pending) return;
  const params = {};
  for (const [key, spec] of Object.entries(state.query.parameters)) {
    const value = $(`param-${key}`).value;
    if (value !== "" || spec.allow_empty) params[key] = ["integer", "number"].includes(spec.type) ? Number(value) : value;
  }
  const token = ++state.token;
  state.pending = true; state.last = null; state.page = 0; $("form-error").hidden = true;
  $("run-query").disabled = true; $("run-query").textContent = "查询执行中…";
  $("execution-caption").textContent = `${state.query.query_id} · 执行中`;
  $("comparison").textContent = "正在等待各引擎响应…"; $("comparison").className = "notice neutral"; render();
  try {
    const data = await getJSON("/api/query", {method: "POST", headers: {"Content-Type": "application/json"}, body: JSON.stringify({query_id: state.query.query_id, params, snapshot_id: $("snapshot-id").value.trim(), limit: Number($("result-limit").value)})});
    if (token !== state.token) return;
    state.last = data;
    $("comparison").textContent = data.comparison.message;
    $("comparison").className = `notice ${data.comparison.status === "match" ? "success" : ["mismatch", "snapshot_mismatch"].includes(data.comparison.status) ? "danger" : "warning"}`;
    $("execution-caption").textContent = `${data.query_id} · ${new Date().toLocaleTimeString("zh-CN", {hour12: false})}`;
  } catch (error) {
    if (token !== state.token) return;
    $("form-error").textContent = error.message; $("form-error").hidden = false;
    $("comparison").textContent = "本次请求未完成，请检查参数或服务状态。"; $("comparison").className = "notice danger";
    $("execution-caption").textContent = "请求失败";
  } finally {
    if (token === state.token) { state.pending = false; $("run-query").disabled = false; $("run-query").textContent = "执行三引擎查询"; render(); }
  }
}
async function history() {
  try {
    const data = await getJSON("/api/benchmark");
    const box = $("benchmark-history");
    if (data.status !== "ok") { box.textContent = data.message; return; }
    box.append(node("p", `${data.snapshot_id} · ${data.repeats} 次测量 · ${data.cache_state}`));
    if (data.dataset_kind === "artificial") box.append(node("p", "人工样本基准，不代表真实规模性能。", "muted"));
    if (!data.passed) box.append(node("p", "该历史实验含失败或结果不一致；下表仅汇总其中成功的测量。", "error-text"));
    if (data.snapshot_id !== state.config.snapshot_id) box.append(node("p", "该历史实验与当前服务快照不同。", "error-text"));
    const table = node("table"), head = node("thead"), row = node("tr");
    ["引擎 / 布局", "查询", "参数", "成功测量", "中位数（ms）"].forEach((t) => row.append(node("th", t))); head.append(row);
    const body = node("tbody"); for (const sample of data.summary) { const tr = node("tr"); [sample.target, sample.query_id, JSON.stringify(sample.params), sample.samples, sample.median_ms.toFixed(2)].forEach((v) => tr.append(node("td", String(v)))); body.append(tr); }
    table.append(head, body); const scroll = node("div", null, "table-scroll"); scroll.append(table); box.append(scroll);
  } catch (_) { $("benchmark-history").textContent = "历史基准记录暂不可用。"; }
}
async function boot() {
  try {
    [state.catalog, state.config] = await Promise.all([getJSON("/api/catalog"), getJSON("/api/config")]);
    $("snapshot-id").value = state.config.snapshot_id;
    if (state.config.graph_browser_url) {
      $("graph-browser-link").href = state.config.graph_browser_url;
      $("graph-browser-link").hidden = false;
    }
    $("dataset-badge").textContent = {artificial: "人工样本 · 演示验证", snapshot: "正式快照", unverified: "数据来源待确认"}[state.config.dataset_kind];
    $("fill-example").hidden = state.config.dataset_kind !== "artificial";
    $("query-search").addEventListener("input", nav); $("query-form").addEventListener("submit", execute);
    $("fill-example").addEventListener("click", fillExample);
    $("clear-form").addEventListener("click", () => { for (const [key, spec] of Object.entries(state.query.parameters)) $(`param-${key}`).value = spec.default ?? ""; });
    $("download-results").addEventListener("click", () => {
      if (!state.last) return;
      const url = URL.createObjectURL(new Blob([JSON.stringify(state.last, null, 2)], {type: "application/json"}));
      const link = node("a"); link.href = url; link.download = `${state.last.query_id}-${state.last.snapshot_id}.json`; link.click(); setTimeout(() => URL.revokeObjectURL(url), 1000);
    });
    selectQuery(state.catalog.queries[0]); history();
  } catch (_) {
    $("boot-error").textContent = "无法读取服务配置，请确认统一查询服务已启动后刷新页面。"; $("boot-error").hidden = false; $("run-query").disabled = true;
  }
}
boot();
