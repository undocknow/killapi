(() => {
  "use strict";

  const docs = window.KILLAPI_DOCS || {};
  const state = {
    provider: "native",
    endpoint: null,
    eventSource: null,
    streamController: null,
    streamRunning: false,
    socketSid: null,
    lastEventId: sessionStorage.getItem("killapi-stream-id") || "",
    history: [],
  };
  const $ = (id) => document.getElementById(id);
  const defaultGraphqlQuery = $("graphql-query")?.value || "";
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
      readJson(`${base}/v1/queue`),
    ]);
    const [status, search, feed, queue] = results;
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
    if (queue.status === "fulfilled") {
      const pending = Number(queue.value.pending || 0);
      const capacity = Number(queue.value.max_pending || 0);
      text("ingest-queue", pending.toLocaleString());
      text("ingest-queue-detail", `${capacity.toLocaleString()} max pending`);
    } else {
      text("ingest-queue", "—");
      text("ingest-queue-detail", "Queue unavailable");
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

  function appendStreamEvent(event, persistCursor = true) {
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
    if (persistCursor && event.lastEventId) {
      state.lastEventId = event.lastEventId;
      sessionStorage.setItem("killapi-stream-id", state.lastEventId);
    }
  }

  function streamSleep(ms, signal) {
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        signal.removeEventListener("abort", onAbort);
        resolve();
      }, ms);
      const onAbort = () => {
        clearTimeout(timer);
        signal.removeEventListener("abort", onAbort);
        reject(new DOMException("Aborted", "AbortError"));
      };
      if (signal.aborted) onAbort();
      else signal.addEventListener("abort", onAbort, { once: true });
    });
  }

  async function streamJson(url, signal) {
    const response = await fetch(url, { signal });
    if (!response.ok) throw new Error(`HTTP ${response.status}`);
    return response.json();
  }

  function emitPollRecord(record) {
    const data = record?.killmail || record;
    const id = record?.killID || record?.killmail_id || record?.id || data?.killmail_id || "";
    appendStreamEvent({ data: JSON.stringify(data), lastEventId: String(id) }, false);
  }

  async function pollQueue(protocol, controller) {
    const signal = controller.signal;
    const queue = $("stream-queue").value.trim() || "portal-demo";
    while (!signal.aborted) {
      let url;
      if (protocol === "redisq") {
        url = new URL(`${baseUrl()}/listen.php`);
        url.searchParams.set("queueID", queue);
        url.searchParams.set("ttw", "10");
      } else {
        url = new URL(`${baseUrl()}/poll/${encodeURIComponent(queue)}`);
        url.searchParams.set("stream", protocol === "kms-fast" ? "fast" : "full");
        url.searchParams.set("ttw", "20");
      }
      try {
        const data = await streamJson(url, signal);
        if (protocol === "redisq") {
          if (data.package) emitPollRecord(data.package);
        } else if (Array.isArray(data)) {
          data.forEach(emitPollRecord);
        }
        text("stream-status", "Connected");
      } catch (error) {
        if (error.name === "AbortError") break;
        text("stream-status", "Retrying…");
        try { await streamSleep(3000, signal); } catch { break; }
      }
    }
  }

  function socketUrl(sid) {
    const url = new URL(`${baseUrl()}/socket.io/`);
    url.searchParams.set("EIO", "4");
    url.searchParams.set("transport", "polling");
    url.searchParams.set("_", String(Date.now()));
    if (sid) url.searchParams.set("sid", sid);
    return url;
  }

  async function socketText(url, signal, options = {}) {
    const response = await fetch(url, { ...options, signal });
    const body = await response.text();
    if (!response.ok) throw new Error(`HTTP ${response.status}: ${body.slice(0, 120)}`);
    return body;
  }

  async function socketSession(controller) {
    const signal = controller.signal;
    const handshake = await socketText(socketUrl(), signal);
    if (!handshake.startsWith("0")) throw new Error("Unexpected Engine.IO handshake");
    const sid = JSON.parse(handshake.slice(1)).sid;
    state.socketSid = sid;
    const url = socketUrl(sid);
    const options = { method: "POST", headers: { "Content-Type": "text/plain" }, body: "40" };
    await socketText(url, signal, options);
    while (!signal.aborted) {
      const payload = await socketText(url, signal);
      for (const packet of payload.split("\u001e")) {
        if (packet === "2") {
          await socketText(url, signal, { ...options, body: "3" });
        } else if (packet.startsWith("42")) {
          const event = JSON.parse(packet.slice(2));
          if (event[0] === "raw-kill") emitPollRecord(event[1]);
        }
      }
      text("stream-status", "Connected");
    }
  }

  async function pollSocket(controller) {
    const signal = controller.signal;
    while (!signal.aborted) {
      try {
        await socketSession(controller);
      } catch (error) {
        if (error.name === "AbortError") break;
        text("stream-status", "Retrying…");
        try { await streamSleep(3000, signal); } catch { break; }
      }
    }
  }

  function connectSse(protocol, controller) {
    const url = protocol === "native"
      ? new URL(`${baseUrl()}/v1/stream`)
      : new URL(`${baseUrl()}/api/feed/stream`);
    if (protocol === "native") {
      url.searchParams.set("since", $("stream-since").value || state.lastEventId || "0");
      url.searchParams.set("include", $("stream-include").value);
    } else {
      url.searchParams.set("topics", $("stream-topics").value.trim() || "all");
      if (state.lastEventId) url.searchParams.set("lastEventId", state.lastEventId);
    }
    const source = new EventSource(url);
    state.eventSource = source;
    source.onopen = () => {
      if (state.eventSource === source) text("stream-status", "Connected");
    };
    source.onmessage = appendStreamEvent;
    source.addEventListener("killmail", appendStreamEvent);
    source.addEventListener("lagged", appendStreamEvent);
    source.onerror = () => {
      if (state.eventSource === source) text("stream-status", "Reconnecting…");
    };
  }

  function connectStream() {
    const protocol = $("stream-protocol").value;
    try { new URL(baseUrl()); } catch { notify("Enter a valid base URL first", true); return; }
    state.streamController?.abort();
    state.eventSource?.close();
    const controller = new AbortController();
    state.streamController = controller;
    state.streamRunning = true;
    text("stream-status", "Connecting…");
    $("stream-connect").disabled = true;
    $("stream-disconnect").disabled = false;
    if (protocol === "native" || protocol === "evekill") {
      connectSse(protocol, controller);
    } else if (protocol === "socket") {
      void pollSocket(controller);
    } else {
      void pollQueue(protocol, controller);
    }
  }

  function disconnectStream() {
    state.streamController?.abort();
    state.streamController = null;
    state.streamRunning = false;
    state.eventSource?.close();
    state.eventSource = null;
    if (state.socketSid) {
      const url = socketUrl(state.socketSid);
      void fetch(url, { method: "POST", headers: { "Content-Type": "text/plain" }, body: "1" }).catch(() => {});
      state.socketSid = null;
    }
    text("stream-status", "Disconnected");
    $("stream-connect").disabled = false;
    $("stream-disconnect").disabled = true;
  }

  function updateStreamFields() {
    const protocol = $("stream-protocol").value;
    $("stream-topics").closest("label").hidden = protocol !== "evekill";
    $("stream-since").closest("label").hidden = protocol !== "native";
    $("stream-include").closest("label").hidden = protocol !== "native";
    $("stream-queue").closest("label").hidden = !["kms-full", "kms-fast", "redisq"].includes(protocol);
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
  $("graphql-form")?.addEventListener("submit", async (event) => {
    event.preventDefault();
    const query = $("graphql-query").value.trim();
    const rawVariables = $("graphql-variables").value.trim();
    let variables;
    try { variables = rawVariables ? JSON.parse(rawVariables) : {}; } catch {
      notify("GraphQL variables must be valid JSON", true);
      return;
    }
    if (!variables || Array.isArray(variables) || typeof variables !== "object") {
      notify("GraphQL variables must be a JSON object", true);
      return;
    }
    const button = $("graphql-run");
    const controller = new AbortController();
    const timeout = setTimeout(() => controller.abort(), 30_000);
    const started = performance.now();
    button.disabled = true;
    button.textContent = "Running…";
    text("graphql-status", "Running query…");
    try {
      const response = await fetch(`${baseUrl()}/graphql`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ query, variables }),
        signal: controller.signal,
      });
      const body = await response.text();
      text("graphql-time", `${Math.round(performance.now() - started)} ms`);
      text("graphql-status", `${response.status} ${response.statusText || "Response"}`);
      $("graphql-response").textContent = formatResponse(body);
      $("graphql-status").classList.toggle("response-status-error", !response.ok || body.includes('"errors"'));
    } catch (error) {
      text("graphql-time", `${Math.round(performance.now() - started)} ms`);
      text("graphql-status", error.name === "AbortError" ? "Query timed out" : "Request failed");
      $("graphql-response").textContent = error.message;
      $("graphql-status").classList.add("response-status-error");
    } finally {
      clearTimeout(timeout);
      button.disabled = false;
      button.textContent = "Run query";
    }
  });
  $("graphql-reset")?.addEventListener("click", () => {
    $("graphql-query").value = defaultGraphqlQuery;
    $("graphql-variables").value = "{\"first\":10}";
    $("graphql-response").textContent = "Run a query to inspect its data and errors.";
    text("graphql-status", "No query sent");
    text("graphql-time", "");
  });
  $("graphql-copy")?.addEventListener("click", () => copyText($("graphql-query").value, "Query copied"));
  $("lookup-form").addEventListener("submit", lookupKillmail);
  $("stream-connect").addEventListener("click", connectStream);
  $("stream-disconnect").addEventListener("click", disconnectStream);
  $("stream-protocol").addEventListener("change", () => {
    disconnectStream();
    updateStreamFields();
  });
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
  updateStreamFields();
  selectProvider("native");
  loadHealth().catch(() => {
    text("service-status", "Offline");
    $("service-dot").classList.add("status-dot-error");
  });
  setInterval(() => loadHealth().catch(() => {}), 30000);
})();
