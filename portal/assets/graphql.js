(() => {
  "use strict";

  const root = document.getElementById("graphiql");
  if (!root || !window.React || !window.ReactDOM || !window.GraphiQL) return;

  const endpoint = () => {
    const base = document.getElementById("base-url").value.trim().replace(/\/+$/, "");
    return `${base}/graphql`;
  };

  async function queryFetcher(params) {
    const response = await fetch(endpoint(), {
      method: "POST",
      headers: { "Content-Type": "application/json", "Accept": "application/graphql-response+json" },
      body: JSON.stringify(params),
    });
    const body = await response.text();
    if (!response.ok) throw new Error(`HTTP ${response.status}: ${body.slice(0, 200)}`);
    return JSON.parse(body);
  }

  async function* subscriptionFetcher(params) {
    const response = await fetch(endpoint(), {
      method: "POST",
      headers: { "Content-Type": "application/json", "Accept": "text/event-stream" },
      body: JSON.stringify(params),
    });
    if (!response.ok) {
      const body = await response.text();
      throw new Error(`HTTP ${response.status}: ${body.slice(0, 200)}`);
    }
    const reader = response.body.getReader();
    const decoder = new TextDecoder();
    let buffer = "";
    while (true) {
      const { done, value } = await reader.read();
      buffer += decoder.decode(value || new Uint8Array(), { stream: !done }).replace(/\r\n/g, "\n");
      let end;
      while ((end = buffer.indexOf("\n\n")) >= 0) {
        const block = buffer.slice(0, end);
        buffer = buffer.slice(end + 2);
        const data = block.split("\n")
          .filter(line => line.startsWith("data:"))
          .map(line => line.slice(5).trimStart())
          .join("\n");
        if (data) yield JSON.parse(data);
      }
      if (done) break;
    }
  }

  const fetcher = params => /^\s*subscription\b/i.test(params.query)
    ? subscriptionFetcher(params)
    : queryFetcher(params);

  const section = document.getElementById("graphql");
  const fullscreenButton = document.getElementById("graphql-fullscreen");
  const updateFullscreenButton = () => {
    const active = document.fullscreenElement === section || section.classList.contains("is-expanded");
    fullscreenButton.textContent = active ? "Exit full screen" : "Full screen";
    fullscreenButton.setAttribute("aria-pressed", String(active));
  };
  fullscreenButton.addEventListener("click", async () => {
    if (document.fullscreenElement) {
      await document.exitFullscreen();
    } else if (section.classList.contains("is-expanded")) {
      section.classList.remove("is-expanded");
    } else if (section.requestFullscreen) {
      try {
        await section.requestFullscreen();
      } catch {
        section.classList.add("is-expanded");
      }
    } else {
      section.classList.add("is-expanded");
    }
    updateFullscreenButton();
  });
  document.addEventListener("fullscreenchange", updateFullscreenButton);
  updateFullscreenButton();

  const defaultQuery = `query Killmails {
  killmails(first: 10) {
    items { id hash time }
    next
  }
}`;

  window.ReactDOM.createRoot(root).render(window.React.createElement(window.GraphiQL, {
    fetcher,
    defaultQuery,
    isHeadersEditorEnabled: true,
    shouldPersistHeaders: true,
  }));
})();
