(() => {
  "use strict";

  const docs = window.KILLAPI_DOCS || {};
  const state = {
    provider: "native",
    endpoint: null,
    eventSource: null,
    lastEventId: sessionStorage.getItem("killapi-stream-id") || "",
    history: [],
  };
  const $ = (id) => document.getElementById(id);
  const text = (id, value) => { $(id).textContent = value; };
  const baseUrl = () => $("base-url").value.trim().replace(/\/+$/, "");
  const escapeHtml = (value) => String(value).replace(/[&<>"']/g, (char) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;"
  })[char]);
  const notify = (message, error = false) => {
    const toast = $("toast");
    toast.textContent = message;
    toast.classList.toggle("is-error", error);
    toast.classList.add("is-visible");
    clearTimeout(notify.timer);
    notify.timer = setTimeout(() => toast.classList.remove("is-visible"), 3500);
  };

  function allEndpoints(provider) {
    return docs[provider] || [];
  }

  function findEndpoint(id) {
    return allEndpoints(state.provider).find((endpoint) => endpoint.id === id);
  }

  function curlFor(endpoint) {
    const path = endpoint.path;
    const method = endpoint.method || "GET";
    const lines = [`curl -i "${baseUrl()}${path}"`];
    if (method !== "GET") lines.push(`-X ${method}`);
    if (endpoint.auth && endpoint.auth !== "None") lines.push(`-H "Authorization: Bearer $API_KEY"`);
    if (endpoint.body && method !== "GET" && method !== "HEAD") {
      lines.push(`-H "Content-Type: application/json"`);
      lines.push(`--data '${endpoint.body.replace(/'/g, "'\\''")}'`);
    }
    return lines.join(" \\\n  ");
  }

  function renderEndpoint() {
    const endpoint = state.endpoint;
    if (!endpoint) return;
    $("endpoint-method").textContent = endpoint.method;
    $("endpoint-method").dataset.method = endpoint.method;
    $("endpoint-path").textContent = endpoint.path;
    text("endpoint-title", endpoint.title);
    text("endpoint-description", endpoint.description);
    text("endpoint-auth", endpoint.auth || "None");
    text("endpoint-response", endpoint.response || "JSON");
    const params = endpoint.params || [];
    $("endpoint-parameters").innerHTML = params.length
      ? `<table><thead><tr><th>Parameter</th><th>Meaning</th></tr></thead><tbody>${params.map(([name, detail]) => `<tr><td><code>${escapeHtml(name)}</code></td><td>${escapeHtml(detail)}</td></tr>`).join("")}</tbody></table>`
      : '<p class="muted">No path parameters.</p>';
    $("curl-example").textContent = curlFor(endpoint);
  }

  function renderEndpointList() {
    const query = $("endpoint-filter").value.trim().toLowerCase();
    const endpoints = allEndpoints(state.provider).filter((endpoint) => {
      return `${endpoint.path} ${endpoint.title} ${endpoint.description}`.toLowerCase().includes(query);
    });
    if (!endpoints.some((endpoint) => endpoint.id === state.endpoint?.id)) {
      state.endpoint = endpoints[0] || null;
    }
    $("endpoint-list").innerHTML = endpoints.length
      ? endpoints.map((endpoint) => `<button class="endpoint-option${endpoint.id === state.endpoint?.id ? " is-selected" : ""}" type="button" role="option" aria-selected="${endpoint.id === state.endpoint?.id}" data-id="${endpoint.id}"><span class="method-badge" data-method="${endpoint.method}">${endpoint.method}</span><span class="endpoint-path">${escapeHtml(endpoint.path)}</span></button>`).join("")
      : '<p class="muted">No endpoints match this filter.</p>';
    document.querySelectorAll(".endpoint-option").forEach((button) => {
      button.addEventListener("click", () => {
        state.endpoint = findEndpoint(button.dataset.id);
        renderEndpoint();
        renderEndpointList();
      });
    });
    renderEndpoint();
  }

  function selectProvider(provider) {
    state.provider = provider;
    state.endpoint = allEndpoints(provider)[0] || null;
    document.querySelectorAll(".provider-tab").forEach((tab) => {
      const selected = tab.dataset.provider === provider;
      tab.classList.toggle("is-active", selected);
      tab.setAttribute("aria-selected", String(selected));
    });
    renderEndpointList();
  }

  function copyText(value, message = "Copied") {
    const done = () => notify(message);
    if (navigator.clipboard?.writeText) {
      navigator.clipboard.writeText(value).then(done).catch(() => fallbackCopy(value, done));
    } else {
      fallbackCopy(value, done);
    }
  }

  function fallbackCopy(value, done) {
    const textarea = document.createElement("textarea");
    textarea.value = value;
    textarea.style.position = "fixed";
    textarea.style.opacity = "0";
    document.body.appendChild(textarea);
    textarea.select();
    try { document.execCommand("copy"); done(); } catch { notify("Copy failed; select the text manually", true); }
    textarea.remove();
  }

  function tryEndpoint() {
    const endpoint = state.endpoint;
    if (!endpoint) return;
    $("request-method").value = endpoint.method;
    $("request-path").value = endpoint.path;
    $("request-body").value = endpoint.body || "";
    $("demo").scrollIntoView({ behavior: "smooth", block: "start" });
    $("request-path").focus();
  }

  async function readJson(url, options) {
    const response = await fetch(url, options);
    const body = await response.text();
    if (!response.ok) throw new Error(`HTTP ${response.status}: ${body.slice(0, 180)}`);
    return JSON.parse(body);
  }

  async function loadHealth() {
    const base = baseUrl();
    const results = await Promise.allSettled([
      readJson(`${base}/v1/status`),
      readJson(`${base}/v1/search/status`),
      readJson(`${base}/api/feed/status`),
    ]);
    const [status, search, feed] = results;
    const healthy = status.status === "fulfilled" && search.status === "fulfilled";
    text("service-status", healthy ? "Operational" : "Partially available");
    $("service-dot").classList.toggle("status-dot-error", !healthy);
    $("service-dot").classList.toggle("status-dot-live", healthy);
    if (status.status === "fulfilled") {
      const value = status.value;
      text("raw-records", Number(value.records || 0).toLocaleString());
      text("raw-lag", `Lag ${value.lag_seconds ?? 0}s`);
    }
    if (search.status === "fulfilled") {
      text("search-docs", Number(search.value.docs || 0).toLocaleString());
      text("search-lag", `Lag ${search.value.lag_events ?? 0} events`);
    }
    if (feed.status === "fulfilled") {
      text("event-head", Number(feed.value.latestSeq || 0).toLocaleString());
      text("feed-clients", Number(feed.value.clients || 0).toLocaleString());
    } else {
      text("event-head", "—");
      text("feed-clients", "—");
    }
    text("refresh-time", new Date().toLocaleTimeString());
  }

  function formatResponse(body) {
    if (!body) return "No response body.";
    try { return JSON.stringify(JSON.parse(body), null, 2); } catch { return body; }
  }

  function loadHistory() {
    try { state.history = JSON.parse(localStorage.getItem("killapi-request-history") || "[]"); } catch { state.history = []; }
    renderHistory();
  }

  function saveHistory() {
    try { localStorage.setItem("killapi-request-history", JSON.stringify(state.history.slice(0, 8))); } catch { /* Storage can be disabled. */ }
  }

  function renderHistory() {
    $("history-list").innerHTML = state.history.length
      ? state.history.map((item, index) => `<div class="history-item"><span>${item.method}</span><button type="button" data-index="${index}">${escapeHtml(item.path)}</button><span>${item.status}</span></div>`).join("")
      : '<p class="muted">No requests yet.</p>';
    document.querySelectorAll(".history-item button").forEach((button) => {
      button.addEventListener("click", () => {
        const item = state.history[Number(button.dataset.index)];
        $("request-method").value = item.method;
        $("request-path").value = item.path;
        $("request-body").value = item.body || "";
      });
    });
  }

  async function sendRequest(event) {
    event.preventDefault();
    const method = $("request-method").value;
    const path = $("request-path").value.trim();
    const rawBody = $("request-body").value.trim();
    let body;
    if (method !== "GET" && method !== "HEAD" && rawBody) {
      try { body = JSON.parse(rawBody); } catch { notify("JSON body must be valid JSON", true); return; }
    }
    const headers = {};
    if (rawBody && method !== "GET" && method !== "HEAD") headers["Content-Type"] = "application/json";
    const token = $("auth-token").value.trim();
    if (token) headers.Authorization = `Bearer ${token}`;
    const button = $("send-request");
    button.disabled = true;
    button.textContent = "Sending…";
    const started = performance.now();
    try {
      const response = await fetch(`${baseUrl()}${path}`, {
        method, headers, body: body ? JSON.stringify(body) : undefined
      });
      const responseBody = await response.text();
      const elapsed = Math.round(performance.now() - started);
      text("response-status", `${response.status} ${response.statusText || "Response"}`);
      text("response-time", `${elapsed} ms`);
      $("response-status").classList.toggle("response-status-success", response.ok);
      $("response-status").classList.toggle("response-status-error", !response.ok);
      $("response-headers").innerHTML = [];
      response.headers.forEach((value, key) => {
        const line = document.createElement("span");
        line.textContent = `${key}: ${value}`;
        $("response-headers").appendChild(line);
      });
      $("response-body").textContent = formatResponse(responseBody);
      state.history.unshift({ method, path, body: rawBody, status: response.status });
      state.history = state.history.slice(0, 8);
      saveHistory();
      renderHistory();
    } catch (error) {
      text("response-status", "Request failed");
      text("response-time", "");
      $("response-headers").innerHTML = "";
      $("response-body").textContent = error.message;
      $("response-status").classList.remove("response-status-success");
      $("response-status").classList.add("response-status-error");
      notify(error.message, true);
    } finally {
      button.disabled = false;
      button.textContent = "Send request";
    }
  }

  async function lookupKillmail(event) {
    event.preventDefault();
    const id = $("lookup-id").value.trim();
    const hash = $("lookup-hash").value.trim();
    const path = hash ? `/api/killID/${id}/?hash=${hash}` : `/api/killID/${id}/`;
    const result = $("lookup-result");
    result.textContent = "Loading…";
    try {
      const data = await readJson(`${baseUrl()}${path}`);
      const record = Array.isArray(data) ? data[0] : data;
      if (!record) throw new Error("No killmail found");
      const value = record.zkb?.totalValue ?? record.totalValue ?? "—";
      result.innerHTML = `<strong>killmail ${escapeHtml(record.killmail_id || record.killID || id)}</strong><span>${escapeHtml(record.killmail_time || record.time || "Unknown time")}</span><span>Total value: ${escapeHtml(value)}</span><span>Hash: ${escapeHtml(record.zkb?.hash || record.killmailHash || "—")}</span>`;
    } catch (error) {
      result.textContent = error.message;
    }
  }

  function renderStreamEmpty() {
    $("stream-events").innerHTML = '<div class="event-empty">Connect to see the next killmail event.</div>';
  }

  function appendStreamEvent(event) {
    const data = event.data;
    let parsed = data;
    try { parsed = JSON.parse(data); } catch { /* Some heartbeats are plain text. */ }
    if (data?.startsWith(":")) return;
    const card = document.createElement("article");
    card.className = "event-card";
    const header = document.createElement("div");
    header.className = "event-card-header";
    const sequence = document.createElement("strong");
    sequence.textContent = `event ${event.lastEventId || "—"}`;
    const time = document.createElement("span");
    time.textContent = parsed?.killmail_time || parsed?.summary?.killmail_time || new Date().toLocaleTimeString();
    header.append(sequence, time);
    const pre = document.createElement("pre");
    pre.textContent = typeof parsed === "string" ? parsed : JSON.stringify(parsed, null, 2);
    card.append(header, pre);
    $("stream-events").querySelector(".event-empty")?.remove();
    $("stream-events").prepend(card);
    while ($("stream-events").children.length > 30) $("stream-events").lastElementChild.remove();
    if (event.lastEventId) {
      state.lastEventId = event.lastEventId;
      sessionStorage.setItem("killapi-stream-id", state.lastEventId);
    }
  }

  function connectStream() {
    if (state.eventSource) state.eventSource.close();
    const topics = $("stream-topics").value.trim() || "all";
    let url;
    try {
      url = new URL(`${baseUrl()}/api/feed/stream`);
      url.searchParams.set("topics", topics);
      if (state.lastEventId) url.searchParams.set("lastEventId", state.lastEventId);
    } catch (error) {
      notify("Enter a valid base URL first", true);
      return;
    }
    const source = new EventSource(url);
    state.eventSource = source;
    text("stream-status", "Connecting…");
    $("stream-connect").disabled = true;
    $("stream-disconnect").disabled = false;
    source.onopen = () => { text("stream-status", "Connected"); };
    source.onmessage = appendStreamEvent;
    source.addEventListener("killmail", appendStreamEvent);
    source.addEventListener("lagged", appendStreamEvent);
    source.onerror = () => { text("stream-status", "Reconnecting…"); };
  }

  function disconnectStream() {
    if (state.eventSource) state.eventSource.close();
    state.eventSource = null;
    text("stream-status", "Disconnected");
    $("stream-connect").disabled = false;
    $("stream-disconnect").disabled = true;
  }

  function toggleTheme() {
    const light = document.documentElement.dataset.theme === "light";
    document.documentElement.dataset.theme = light ? "dark" : "light";
    try { localStorage.setItem("killapi-theme", light ? "dark" : "light"); } catch { /* Ignore storage errors. */ }
  }

  document.querySelectorAll(".provider-tab").forEach((tab) => {
    tab.addEventListener("click", () => selectProvider(tab.dataset.provider));
  });
  $("endpoint-filter").addEventListener("input", renderEndpointList);
  $("try-endpoint").addEventListener("click", tryEndpoint);
  $("copy-curl").addEventListener("click", () => copyText($("curl-example").textContent, "curl copied"));
  $("copy-curl-secondary").addEventListener("click", () => copyText($("curl-example").textContent, "curl copied"));
  $("request-form").addEventListener("submit", sendRequest);
  $("lookup-form").addEventListener("submit", lookupKillmail);
  $("stream-connect").addEventListener("click", connectStream);
  $("stream-disconnect").addEventListener("click", disconnectStream);
  $("stream-clear").addEventListener("click", renderStreamEmpty);
  $("refresh-health").addEventListener("click", loadHealth);
  $("theme-toggle").addEventListener("click", toggleTheme);
  document.querySelectorAll(".sample-button").forEach((button) => {
    button.addEventListener("click", () => {
      $("request-method").value = button.dataset.method;
      $("request-path").value = button.dataset.path;
      $("request-body").value = button.dataset.body || "";
    });
  });

  try {
    const saved = localStorage.getItem("killapi-theme");
    if (saved) document.documentElement.dataset.theme = saved;
  } catch { /* Ignore storage errors. */ }
  $("base-url").value = window.location.origin;
  loadHistory();
  renderStreamEmpty();
  selectProvider("native");
  loadHealth().catch(() => {
    text("service-status", "Offline");
    $("service-dot").classList.add("status-dot-error");
  });
  setInterval(() => loadHealth().catch(() => {}), 30000);
})();
