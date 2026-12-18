(() => {
  "use strict";

  const state = {
    view: "wire", // "wire" | "firehose" | "agent"
    selectedAgentId: null,
    selectedWireId: null,
    inspectorDismissed: false,
    wiTab: "parsed",
    agTab: "context",
    selectedVfsFile: "status",
    showUtility: false,
    agentFilter: "",
    wireFilter: "all",
    wireSearch: "",
    fhChannel: "all",
    fhSearch: "",
    fhAutoscroll: true,
    snapshot: null,
    wireEvents: [],
    wireStats: null,
    wireSynthetic: false,
    firehose: [],
    agentDetail: null,
    agentDetailDigest: "",
    traceRawMode: false,
    pendingAgentRefresh: null,
  };

  const MAX_FIREHOSE = 600;
  const MAX_WIRE = 300;

  // --- Safe DOM helpers ---
  function el(tag, props = {}, ...children) {
    const node = document.createElement(tag);
    for (const [k, v] of Object.entries(props)) {
      if (v === undefined || v === null || v === false) continue;
      if (k === "className") node.className = v;
      else if (k === "textContent") node.textContent = v;
      else if (k === "dataset") {
        for (const [dk, dv] of Object.entries(v)) {
          if (dv !== undefined && dv !== null) node.dataset[dk] = String(dv);
        }
      } else if (k.startsWith("on") && typeof v === "function") {
        node.addEventListener(k.slice(2).toLowerCase(), v);
      } else if (v === true) {
        node.setAttribute(k, "");
      } else {
        node.setAttribute(k, String(v));
      }
    }
    for (const ch of children.flat()) {
      if (ch === null || ch === undefined || ch === false) continue;
      node.append(typeof ch === "string" || typeof ch === "number" ? document.createTextNode(String(ch)) : ch);
    }
    return node;
  }

  function clear(node) {
    node.replaceChildren();
  }

  // --- Formatters ---
  function fmtTokens(n) {
    n = Number(n) || 0;
    if (n >= 1_000_000) return (n / 1_000_000).toFixed(2) + "M";
    if (n >= 10_000) return (n / 1_000).toFixed(1) + "k";
    if (n >= 1_000) return (n / 1_000).toFixed(2) + "k";
    return String(n);
  }

  function fmtBytes(b) {
    b = Number(b) || 0;
    if (b === 0) return "—";
    if (b >= 1024 * 1024) return (b / (1024 * 1024)).toFixed(1) + " MB";
    if (b >= 1024) return (b / 1024).toFixed(1) + " KB";
    return b + " B";
  }

  function fmtClock(iso) {
    if (!iso) return "";
    const d = new Date(iso);
    if (Number.isNaN(d.getTime())) return String(iso).slice(11, 19);
    return d.toLocaleTimeString([], { hour12: false, hour: "2-digit", minute: "2-digit", second: "2-digit" });
  }

  function fmtDur(ms) {
    ms = Number(ms) || 0;
    if (ms <= 0) return "—";
    if (ms >= 1000) return (ms / 1000).toFixed(2) + "s";
    return ms + "ms";
  }

  function prettyJSON(raw) {
    if (!raw) return "";
    try {
      return JSON.stringify(JSON.parse(raw), null, 2);
    } catch {
      return raw;
    }
  }

  function makeSparkline(hist) {
    const svgNS = "http://www.w3.org/2000/svg";
    const svg = document.createElementNS(svgNS, "svg");
    svg.setAttribute("class", "sparkline");
    svg.setAttribute("viewBox", "0 0 46 14");
    svg.setAttribute("aria-hidden", "true");
    if (!hist || hist.length === 0) return svg;
    const max = Math.max(...hist, 1);
    const nonZero = hist.some((v) => v > 0.05);
    if (!nonZero) return svg;
    const w = 46 / Math.max(hist.length, 1);
    hist.forEach((v, idx) => {
      const h = Math.max(1.5, (v / max) * 13);
      const rect = document.createElementNS(svgNS, "rect");
      rect.setAttribute("x", (idx * w + 0.5).toFixed(1));
      rect.setAttribute("y", (14 - h).toFixed(1));
      rect.setAttribute("width", Math.max(1.5, w - 1).toFixed(1));
      rect.setAttribute("height", h.toFixed(1));
      rect.setAttribute("rx", "1");
      rect.setAttribute("fill", "currentColor");
      rect.setAttribute("opacity", v > 0.05 ? "0.85" : "0.18");
      svg.appendChild(rect);
    });
    return svg;
  }

  function splitHarnessInjections(text) {
    const re = /(<(?:system-reminder|ADDITIONAL_METADATA|USER_SETTINGS_CHANGE)>[\s\S]*?<\/(?:system-reminder|ADDITIONAL_METADATA|USER_SETTINGS_CHANGE)>)/gi;
    const segments = [];
    let last = 0;
    let m;
    while ((m = re.exec(text)) !== null) {
      if (m.index > last) {
        const plain = text.slice(last, m.index).replace(/<\/?USER_REQUEST>/gi, "").trim();
        if (plain) segments.push({ kind: "text", text: plain });
      }
      const tagMatch = m[1].match(/^<([a-zA-Z_-]+)>/);
      segments.push({ kind: "reminder", tag: tagMatch ? tagMatch[1] : "system-reminder", text: m[1].trim() });
      last = m.index + m[0].length;
    }
    if (last < text.length) {
      const tail = text.slice(last).replace(/<\/?USER_REQUEST>/gi, "").trim();
      if (tail) segments.push({ kind: "text", text: tail });
    }
    if (segments.length === 0 && text.trim()) {
      segments.push({ kind: "text", text: text.trim() });
    }
    return segments;
  }

  // --- Toast notifications ---
  function toast(msg, kind = "ok") {
    const region = document.getElementById("toast-region");
    const node = el("div", { className: `toast toast-${kind}`, textContent: msg });
    region.appendChild(node);
    setTimeout(() => node.remove(), 3400);
  }

  async function copyText(str, label = "Copied") {
    try {
      await navigator.clipboard.writeText(str);
      toast(label, "ok");
    } catch {
      toast("Clipboard unavailable", "err");
    }
  }

  function makeCodeBlock(text, label, copyVal) {
    const wrap = el("div");
    if (label || copyVal !== undefined) {
      wrap.appendChild(
        el(
          "div",
          { className: "code-block-header" },
          el("span", { textContent: label || "" }),
          copyVal !== undefined
            ? el("button", {
                type: "button",
                className: "btn btn-ghost btn-xs",
                textContent: "Copy",
                onClick: () => copyText(copyVal, "Copied to clipboard"),
              })
            : null
        )
      );
    }
    const pre = el(
      "pre",
      { className: "code-block", role: "region", tabindex: "0", "aria-label": label || "Code output" },
      el("code", { textContent: text || "" })
    );
    wrap.appendChild(pre);
    return wrap;
  }

  // --- Navigation & View Switching ---
  function setView(view, agentId = null) {
    state.view = view;
    if (view === "agent" && agentId) {
      const changed = state.selectedAgentId !== agentId;
      state.selectedAgentId = agentId;
      if (changed) {
        state.agentDetail = null;
        state.agentDetailDigest = "";
        fetchAgentDetail(agentId);
      }
    }

    document.getElementById("view-wire").hidden = view !== "wire";
    document.getElementById("view-firehose").hidden = view !== "firehose";
    document.getElementById("view-agent").hidden = view !== "agent";

    document.getElementById("nav-wire").setAttribute("aria-current", view === "wire" ? "page" : "false");
    document.getElementById("nav-firehose").setAttribute("aria-current", view === "firehose" ? "page" : "false");

    renderAgentList();
    if (view === "wire") renderWireTable();
    if (view === "firehose") renderFirehose();
    if (view === "agent" && state.selectedAgentId) fetchAgentDetail(state.selectedAgentId);
  }

  // --- Snapshot & Topbar Rendering ---
  function renderSnapshot(snap) {
    state.snapshot = snap;
    const d = snap.daemon || {};
    const t = snap.totals || {};
    const ws = snap.wire_stats || {};

    const connPill = document.getElementById("conn-pill");
    const connLabel = document.getElementById("conn-label");
    if (snap.error) {
      connPill.dataset.state = "error";
      connLabel.textContent = "Unmounted";
    } else if (d.running) {
      connPill.dataset.state = "live";
      connLabel.textContent = "LIVE";
    } else {
      connPill.dataset.state = "live";
      connLabel.textContent = "Mount Only";
    }

    const errBanner = document.getElementById("mount-error-banner");
    if (snap.error) {
      errBanner.hidden = false;
      errBanner.textContent = snap.error;
    } else {
      errBanner.hidden = true;
    }

    document.getElementById("proxy-addr-chip").textContent = d.proxy_addr ? `proxy ${d.proxy_addr}` : "proxy —";
    document.getElementById("mount-chip").textContent = d.mount_point || "~/.agt/fs";
    document.getElementById("pipe-proxy-addr").textContent = d.proxy_addr || "127.0.0.1:8899";

    const agentCount = state.showUtility ? t.agents + t.utility : t.agents;
    document.getElementById("kpi-agents").textContent = String(agentCount || 0);
    document.getElementById("kpi-streaming").textContent = String(t.streaming || 0);
    document.getElementById("kpi-tokens").textContent = `${fmtTokens(t.input_tokens)} in / ${fmtTokens(t.output_tokens)} out`;
    document.getElementById("kpi-rate").textContent = t.rate > 0.2 ? `${t.rate.toFixed(1)} tok/s` : "—";
    document.getElementById("kpi-wire").textContent = `${ws.total_mitm || 0} / ${ws.total_passthrough || 0}`;

    document.getElementById("sidebar-agent-count").textContent = String(agentCount || 0);
    document.getElementById("badge-wire").textContent = String(state.wireEvents.length);

    renderAgentList();
    renderWirePipeline();

    if (state.view === "agent" && state.selectedAgentId) {
      const stillExists = (snap.agents || []).some((a) => a.id === state.selectedAgentId);
      if (stillExists) {
        scheduleAgentDetailRefresh();
      }
    }
  }

  function renderAgentList() {
    const list = document.getElementById("agent-list");
    const snap = state.snapshot;
    clear(list);
    if (!snap || !snap.agents || snap.agents.length === 0) {
      list.appendChild(el("li", { className: "empty-state", textContent: "No active agent sessions yet." }));
      return;
    }

    const q = state.agentFilter.trim().toLowerCase();
    const visible = snap.agents.filter((a) => {
      if (a.utility && !state.showUtility) return false;
      if (!q) return true;
      return (
        (a.label || "").toLowerCase().includes(q) ||
        (a.model || "").toLowerCase().includes(q) ||
        (a.process || "").toLowerCase().includes(q) ||
        String(a.pid || "").includes(q) ||
        (a.provider || "").toLowerCase().includes(q)
      );
    });

    if (visible.length === 0) {
      list.appendChild(el("li", { className: "empty-state", textContent: "No matching agents." }));
      return;
    }

    for (const a of visible) {
      const isSelected = state.view === "agent" && state.selectedAgentId === a.id;
      const topRow = el(
        "div",
        { className: "agent-row-top" },
        a.branch ? el("span", { className: "tree-branch", textContent: a.branch }) : null,
        el("span", { className: "provider-dot", dataset: { provider: a.provider }, "aria-hidden": "true" }),
        el("span", { className: "agent-row-label", textContent: a.label }),
        el("span", { className: "state-badge", dataset: { state: a.state }, textContent: a.state })
      );

      const procStr = a.process ? `${a.process}:${a.pid || ""}` : a.source;
      const metaRow = el(
        "div",
        { className: "agent-row-meta" },
        el("span", { className: "agent-row-model", textContent: `${a.model || "—"} · ${procStr}` }),
        el(
          "span",
          { className: "mono", textContent: a.rate > 0.2 ? `${a.rate.toFixed(0)}/s` : `${a.turns}t · ${fmtTokens(a.input_tokens + a.output_tokens)}` }
        )
      );

      const sparkWrap = el(
        "div",
        { className: "agent-row-meta" },
        el("span", { className: "agent-row-activity", textContent: a.last_activity ? `${a.last_channel ? a.last_channel + ": " : ""}${a.last_activity}` : a.slug }),
        makeSparkline(a.hist)
      );

      const btn = el(
        "button",
        {
          type: "button",
          className: "agent-row-btn",
          "aria-current": isSelected ? "true" : "false",
          onClick: () => setView("agent", a.id),
        },
        topRow,
        metaRow,
        sparkWrap
      );
      list.appendChild(el("li", {}, btn));
    }
  }

  // --- Wire Tap Rendering ---
  function upsertWireEvent(ev) {
    const idx = state.wireEvents.findIndex((e) => e.id === ev.id);
    if (idx >= 0) {
      state.wireEvents[idx] = ev;
    } else {
      state.wireEvents.push(ev);
      if (state.wireEvents.length > MAX_WIRE) {
        state.wireEvents.shift();
      }
    }
    document.getElementById("badge-wire").textContent = String(state.wireEvents.length);
    if (state.view === "wire") {
      renderWirePipeline();
      renderWireTable();
      if (state.selectedWireId === ev.id) {
        renderWireInspector(ev);
      }
    }
    if (state.view === "agent" && ev.session_id === state.selectedAgentId) {
      scheduleAgentDetailRefresh();
    }
  }

  function renderWirePipeline() {
    const procs = new Map();
    const mitmHosts = new Set();
    const passHosts = new Set();
    let mitmCount = 0;
    let patchedCount = 0;
    let spliceCount = 0;

    for (const ev of state.wireEvents) {
      if (ev.process) procs.set(`${ev.process}:${ev.pid || ""}`, ev.provider || "");
      if (ev.kind === "mitm") {
        mitmCount++;
        if (ev.patched) patchedCount++;
        if (ev.host) mitmHosts.add(ev.host);
      } else if (ev.kind === "passthrough") {
        spliceCount++;
        if (ev.host) passHosts.add(ev.host);
      }
    }
    if (state.snapshot && state.snapshot.agents) {
      for (const a of state.snapshot.agents) {
        if (a.process && !a.utility) procs.set(`${a.process}:${a.pid || ""}`, a.provider);
      }
    }

    const ws = state.wireStats || (state.snapshot && state.snapshot.wire_stats) || {};
    document.getElementById("pipe-mitm-count").textContent = `${ws.total_mitm || mitmCount} MITM`;
    document.getElementById("pipe-patched-count").textContent = `${ws.total_patched || patchedCount} Patched`;
    document.getElementById("pipe-splice-count").textContent = `${ws.total_passthrough || spliceCount} Blind Splice`;

    const procWrap = document.getElementById("pipe-processes");
    clear(procWrap);
    if (procs.size === 0) {
      procWrap.appendChild(el("span", { className: "muted", textContent: "No local processes observed yet" }));
    } else {
      for (const [label, prov] of Array.from(procs.entries()).slice(0, 6)) {
        procWrap.appendChild(
          el(
            "span",
            { className: "chip mono" },
            prov ? el("span", { className: "provider-dot", dataset: { provider: prov }, "aria-hidden": "true" }) : null,
            label
          )
        );
      }
    }

    const hostWrap = document.getElementById("pipe-hosts");
    clear(hostWrap);
    if (mitmHosts.size === 0 && passHosts.size === 0) {
      hostWrap.appendChild(el("span", { className: "muted", textContent: "No upstream hosts yet" }));
    } else {
      for (const h of Array.from(mitmHosts).slice(0, 4)) {
        hostWrap.appendChild(el("span", { className: "chip chip-sky mono", textContent: h }));
      }
      for (const h of Array.from(passHosts).slice(0, 3)) {
        hostWrap.appendChild(el("span", { className: "chip chip-muted mono", textContent: `🔒 ${h}` }));
      }
    }

    document.getElementById("wire-synthetic-banner").hidden = !state.wireSynthetic;
  }

  function renderWireTable() {
    const tbody = document.getElementById("wire-tbody");
    const empty = document.getElementById("wire-empty");
    clear(tbody);

    const q = state.wireSearch.trim().toLowerCase();
    const filtered = state.wireEvents
      .slice()
      .reverse()
      .filter((ev) => {
        if (state.wireFilter === "mitm" && ev.kind !== "mitm") return false;
        if (state.wireFilter === "patched" && !ev.patched) return false;
        if (state.wireFilter === "passthrough" && ev.kind !== "passthrough") return false;
        if (state.wireFilter === "http" && ev.kind !== "http") return false;
        if (state.wireFilter === "error" && ev.state !== "error" && !(ev.status >= 400)) return false;
        if (!q) return true;
        return (
          (ev.host || "").toLowerCase().includes(q) ||
          (ev.path || "").toLowerCase().includes(q) ||
          (ev.model || "").toLowerCase().includes(q) ||
          (ev.session_label || "").toLowerCase().includes(q) ||
          (ev.process || "").toLowerCase().includes(q) ||
          String(ev.pid || "").includes(q)
        );
      });

    empty.hidden = filtered.length > 0;

    for (const ev of filtered) {
      let modeClass = "mode-mitm";
      let modeText = "MITM";
      if (ev.kind === "passthrough") {
        modeClass = "mode-passthrough";
        modeText = "SPLICE";
      } else if (ev.kind === "http") {
        modeClass = "mode-http";
        modeText = "HTTP";
      } else if (ev.patched) {
        modeClass = "mode-patched";
        modeText = "PATCHED";
      }

      let statusNode;
      if (ev.state === "in_flight") {
        statusNode = el("span", { className: "status-live", textContent: ev.status ? `${ev.status} …` : "LIVE…" });
      } else if (ev.state === "paused") {
        statusNode = el("span", { className: "status-live", textContent: "HOLD" });
      } else if (ev.state === "error" || ev.status >= 400) {
        statusNode = el("span", { className: "status-err", textContent: ev.status ? String(ev.status) : "ERR" });
      } else {
        statusNode = el("span", { className: "status-ok", textContent: ev.status ? String(ev.status) : "200" });
      }

      const endpoint = ev.kind === "passthrough" ? `CONNECT ${ev.host}` : `${ev.method || "POST"} ${ev.host}${ev.path || ""}`;
      const procText = ev.process ? `${ev.process}:${ev.pid || ""}` : ev.kind === "passthrough" ? "blind tcp" : "—";
      const totalBytes = (ev.req_bytes || 0) + (ev.resp_bytes || 0);

      const tr = el(
        "tr",
        {
          className: `wire-row ${ev.kind === "passthrough" ? "wire-row-passthrough" : ""}`,
          "aria-selected": state.selectedWireId === ev.id ? "true" : "false",
          tabindex: "0",
          onClick: () => selectWireEvent(ev.id),
          onKeydown: (e) => {
            if (e.key === "Enter" || e.key === " ") {
              e.preventDefault();
              selectWireEvent(ev.id);
            }
          },
        },
        el("td", { className: "mono muted", textContent: fmtClock(ev.time) }),
        el("td", {}, el("span", { className: `mode-badge ${modeClass}`, textContent: modeText })),
        el("td", { className: "mono muted", textContent: procText }),
        el(
          "td",
          {},
          ev.session_label
            ? el(
                "span",
                { className: "chip mono" },
                el("span", { className: "provider-dot", dataset: { provider: ev.provider }, "aria-hidden": "true" }),
                ev.session_label
              )
            : el("span", { className: "muted", textContent: "—" })
        ),
        el("td", { className: "wire-req-cell", title: endpoint, textContent: endpoint }),
        el("td", { className: "mono", textContent: ev.model || "—" }),
        el("td", {}, statusNode),
        el("td", { className: "num muted", textContent: fmtDur(ev.duration_ms) }),
        el("td", { className: "num muted", textContent: fmtBytes(totalBytes) })
      );
      tbody.appendChild(tr);
    }
  }

  function selectWireEvent(id) {
    state.selectedWireId = id;
    state.inspectorDismissed = false;
    renderWireTable();
    const ev = state.wireEvents.find((e) => e.id === id);
    if (ev) renderWireInspector(ev);
  }

  function renderWireInspector(ev) {
    document.getElementById("wire-inspector-empty").hidden = true;
    document.getElementById("wire-inspector-body").hidden = false;

    const badge = document.getElementById("wi-mode-badge");
    badge.className = "mode-badge " + (ev.kind === "passthrough" ? "mode-passthrough" : ev.patched ? "mode-patched" : ev.kind === "http" ? "mode-http" : "mode-mitm");
    badge.textContent = ev.kind === "passthrough" ? "BLIND SPLICE" : ev.patched ? "MITM · PATCHED" : ev.kind === "http" ? "TRANSPARENT HTTP" : "MITM DECRYPTED";

    document.getElementById("wi-endpoint").textContent =
      ev.kind === "passthrough" ? `CONNECT ${ev.host}` : `${ev.method || "POST"} https://${ev.host}${ev.path || ""}`;

    const jumpBtn = document.getElementById("wi-jump-agent");
    if (ev.session_id) {
      jumpBtn.hidden = false;
      jumpBtn.onclick = () => setView("agent", ev.session_id);
    } else {
      jumpBtn.hidden = true;
    }

    const meta = document.getElementById("wi-meta");
    clear(meta);
    if (ev.model) meta.appendChild(el("span", { className: "chip mono", textContent: ev.model }));
    if (ev.process) meta.appendChild(el("span", { className: "chip chip-muted mono", textContent: `${ev.process} (pid ${ev.pid})` }));
    if (ev.endpoint_kind) meta.appendChild(el("span", { className: "chip chip-muted mono", textContent: ev.endpoint_kind }));
    if (ev.stream) meta.appendChild(el("span", { className: "chip chip-sky mono", textContent: "SSE stream" }));
    if (ev.status) meta.appendChild(el("span", { className: `chip mono ${ev.status >= 400 ? "chip-red" : "chip-emerald"}`, textContent: `HTTP ${ev.status}` }));
    if (ev.duration_ms) meta.appendChild(el("span", { className: "chip chip-muted mono", textContent: fmtDur(ev.duration_ms) }));
    if (ev.req_bytes) meta.appendChild(el("span", { className: "chip chip-muted mono", textContent: `↑ ${fmtBytes(ev.req_bytes)}` }));
    if (ev.resp_bytes) meta.appendChild(el("span", { className: "chip chip-muted mono", textContent: `↓ ${fmtBytes(ev.resp_bytes)}` }));

    const patchBanner = document.getElementById("wi-patch-banner");
    clear(patchBanner);
    if (ev.kind === "passthrough") {
      patchBanner.className = "wire-patch-banner wire-patch-splice";
      patchBanner.textContent = "Non-LLM domain — spliced as raw encrypted TCP bytes with zero TLS interception.";
    } else if (ev.patched) {
      patchBanner.className = "wire-patch-banner wire-patch-modified";
      const parts = [];
      if (ev.patch_model) parts.push(`model -> ${ev.patch_model}`);
      if (ev.patch_system_len) parts.push(`system replaced (${ev.patch_system_len}B)`);
      if (ev.patch_reveal_thinking) parts.push(`reveal-thinking (${ev.config_in || "none"} -> ${ev.config_out || "on"})`);
      patchBanner.appendChild(el("strong", { textContent: "Patched on the wire:" }));
      patchBanner.appendChild(el("code", { textContent: parts.join(" · ") || "body modified" }));
    } else {
      patchBanner.className = "wire-patch-banner wire-patch-clean";
      patchBanner.textContent = "Forwarded byte-for-byte untouched — agt observed this turn without modifying the request body.";
    }

    // Panel 1: Parsed Payload
    const pParsed = document.getElementById("wi-panel-parsed");
    clear(pParsed);
    pParsed.appendChild(buildParsedWireView(ev));

    // Panel 2: Request JSON
    const pJson = document.getElementById("wi-panel-json");
    clear(pJson);
    const jsonWrap = el("div", { className: "panel-pad" });
    if (ev.req_body) {
      const formatted = prettyJSON(ev.req_body);
      jsonWrap.appendChild(makeCodeBlock(formatted, `Client Request Body (${fmtBytes(ev.req_bytes)})`, formatted));
    } else if (ev.kind === "passthrough") {
      jsonWrap.appendChild(el("div", { className: "empty-state", textContent: "Encrypted TLS tunnel — agt never decrypted this connection." }));
    } else {
      jsonWrap.appendChild(el("div", { className: "empty-state", textContent: "Raw request body not captured (restart agtd to enable live wire body capture)." }));
    }
    pJson.appendChild(jsonWrap);

    // Panel 3: Wire Patch Diff
    const pDiff = document.getElementById("wi-panel-diff");
    clear(pDiff);
    pDiff.appendChild(buildWirePatchDiffView(ev));

    // Panel 4: Headers
    const pHeaders = document.getElementById("wi-panel-headers");
    clear(pHeaders);
    const hWrap = el("div", { className: "panel-pad" });
    if (ev.req_headers || ev.resp_headers) {
      hWrap.appendChild(buildHeadersSection("Request Headers (credentials redacted)", ev.req_headers));
      hWrap.appendChild(buildHeadersSection("Response Headers", ev.resp_headers));
    } else {
      hWrap.appendChild(el("div", { className: "empty-state", textContent: "No HTTP headers captured for this event." }));
    }
    pHeaders.appendChild(hWrap);

    // Panel 5: Response
    const pResp = document.getElementById("wi-panel-response");
    clear(pResp);
    const rWrap = el("div", { className: "panel-pad" });
    if (ev.error) {
      rWrap.appendChild(el("div", { className: "banner banner-error", textContent: ev.error }));
    }
    if (ev.resp_preview) {
      const formatted = prettyJSON(ev.resp_preview);
      rWrap.appendChild(makeCodeBlock(formatted, ev.stream ? "Parsed SSE Stream Output" : "Response Body", formatted));
    } else {
      rWrap.appendChild(el("div", { className: "empty-state", textContent: ev.state === "in_flight" ? "Streaming response in progress…" : "No response preview captured." }));
    }
    pResp.appendChild(rWrap);
  }

  function buildParsedWireView(ev) {
    const wrap = el("div", { className: "panel-pad" });
    if (ev.kind === "passthrough") {
      wrap.appendChild(
        el(
          "div",
          { className: "empty-state" },
          el("p", { textContent: `Selective MITM skipped ${ev.host}` }),
          el("p", { className: "muted", textContent: "Only known LLM API hosts are TLS-intercepted; everything else is spliced blindly at TCP level." })
        )
      );
      return wrap;
    }
    if (!ev.req_body) {
      wrap.appendChild(
        el(
          "div",
          { className: "empty-state" },
          el("p", { textContent: "Summary reconstructed from trace file." }),
          ev.session_id
            ? el("button", {
                type: "button",
                className: "btn btn-primary btn-sm",
                textContent: `Open ${ev.session_label || "Agent"} Conversation →`,
                onClick: () => setView("agent", ev.session_id),
              })
            : null
        )
      );
      return wrap;
    }

    let doc;
    try {
      doc = JSON.parse(ev.req_body);
    } catch {
      wrap.appendChild(makeCodeBlock(ev.req_body, "Unparsed Request Body", ev.req_body));
      return wrap;
    }
    const target = doc.request && typeof doc.request === "object" ? doc.request : doc;

    // 1. Reasoning / Generation config summary
    const cfgItems = [];
    if (target.max_tokens) cfgItems.push(`max_tokens: ${target.max_tokens}`);
    if (target.max_output_tokens) cfgItems.push(`max_output_tokens: ${target.max_output_tokens}`);
    if (target.temperature !== undefined) cfgItems.push(`temp: ${target.temperature}`);
    if (target.thinking) cfgItems.push(`thinking: ${JSON.stringify(target.thinking)}`);
    if (target.reasoning) cfgItems.push(`reasoning: ${JSON.stringify(target.reasoning)}`);
    if (target.generationConfig?.thinkingConfig) {
      cfgItems.push(`thinkingConfig: ${JSON.stringify(target.generationConfig.thinkingConfig)}`);
    }
    if (cfgItems.length > 0) {
      wrap.appendChild(
        el(
          "div",
          { className: "inspector-meta" },
          ...cfgItems.map((c) => el("span", { className: "chip chip-violet mono", textContent: c }))
        )
      );
    }

    // 2. Declared Tools
    const toolNames = extractToolNames(target);
    if (toolNames.length > 0) {
      const d = el(
        "details",
        { className: "disclosure disclosure-tool", open: true },
        el("summary", { textContent: `Declared Tools on the Wire (${toolNames.length})` }),
        el(
          "div",
          { className: "disclosure-body" },
          el(
            "div",
            { className: "inspector-meta" },
            ...toolNames.map((n) => el("span", { className: "chip mono", textContent: n }))
          )
        )
      );
      wrap.appendChild(d);
    }

    // 3. System Prompt
    const sysText = extractSystemPrompt(target);
    if (sysText) {
      wrap.appendChild(
        el(
          "details",
          { className: "disclosure" },
          el("summary", { textContent: `System Prompt (${fmtBytes(sysText.length)} · ~${fmtTokens(Math.round(sysText.length / 4))} tok)` }),
          el("div", { className: "disclosure-body" }, makeCodeBlock(sysText, "System Prompt", sysText))
        )
      );
    }

    // 4. Messages summary
    const rawMsgs = target.messages || target.input || target.contents || [];
    if (Array.isArray(rawMsgs) && rawMsgs.length > 0) {
      wrap.appendChild(
        el("div", { className: "code-block-header" }, el("span", { textContent: `Messages in Request (${rawMsgs.length} items — showing latest 6)` }))
      );
      const slice = rawMsgs.slice(-6);
      slice.forEach((m, i) => {
        const idx = rawMsgs.length - slice.length + i;
        const role = m.role || m.type || "item";
        const preview = extractRawMsgPreview(m);
        wrap.appendChild(
          el(
            "details",
            { className: "disclosure", open: i === slice.length - 1 },
            el("summary", { textContent: `#${idx} · ${role} (${fmtBytes(preview.length)})` }),
            el("div", { className: "disclosure-body" }, renderTextWithReminders(preview))
          )
        );
      });
    }

    return wrap;
  }

  function extractToolNames(doc) {
    const names = [];
    if (!Array.isArray(doc.tools)) return names;
    for (const t of doc.tools) {
      if (!t || typeof t !== "object") continue;
      if (t.name) names.push(t.name);
      else if (t.function?.name) names.push(t.function.name);
      else if (Array.isArray(t.functionDeclarations)) {
        for (const fd of t.functionDeclarations) {
          if (fd?.name) names.push(fd.name);
        }
      }
    }
    return names;
  }

  function extractSystemPrompt(doc) {
    if (typeof doc.system === "string") return doc.system;
    if (Array.isArray(doc.system)) return doc.system.map((b) => b?.text || "").filter(Boolean).join("\n\n");
    if (typeof doc.instructions === "string") return doc.instructions;
    if (doc.systemInstruction?.parts) {
      return doc.systemInstruction.parts.map((p) => p?.text || "").filter(Boolean).join("\n\n");
    }
    return "";
  }

  function extractRawMsgPreview(m) {
    if (typeof m === "string") return m;
    if (typeof m.content === "string") return m.content;
    if (Array.isArray(m.content)) {
      return m.content
        .map((p) => {
          if (typeof p === "string") return p;
          if (p.type === "text" || p.type === "input_text" || p.type === "output_text") return p.text || "";
          if (p.type === "thinking") return `[thinking] ${p.thinking || ""}`;
          if (p.type === "tool_use") return `[tool_call] ${p.name}(${JSON.stringify(p.input)})`;
          if (p.type === "tool_result") return `[tool_result ${p.tool_use_id}] ${typeof p.content === "string" ? p.content : JSON.stringify(p.content)}`;
          return JSON.stringify(p);
        })
        .join("\n");
    }
    if (Array.isArray(m.parts)) {
      return m.parts.map((p) => p.text || JSON.stringify(p)).join("\n");
    }
    return JSON.stringify(m, null, 2);
  }

  function buildWirePatchDiffView(ev) {
    const wrap = el("div", { className: "panel-pad" });
    if (!ev.patched) {
      wrap.appendChild(
        el(
          "div",
          { className: "empty-state" },
          el("p", { textContent: "No modifications were applied to this request." }),
          el("p", { className: "muted", textContent: "Toggle Reveal Thinking, Swap Model, or System Prompt on an agent to see live wire patches here." })
        )
      );
      return wrap;
    }

    if (ev.config_in || ev.config_out) {
      wrap.appendChild(
        el(
          "div",
          { className: "diff-grid" },
          el("div", { className: "diff-pane" }, el("div", { className: "pipeline-title", textContent: "Client Sent (Reasoning Config)" }), el("code", { textContent: ev.config_in || "<none>" })),
          el("div", { className: "diff-pane" }, el("div", { className: "pipeline-title", textContent: "agt Forwarded Upstream" }), el("code", { textContent: ev.config_out || "<none>" }))
        )
      );
    }

    if (ev.req_body && ev.patched_body) {
      try {
        const orig = JSON.parse(ev.req_body);
        const mod = JSON.parse(ev.patched_body);
        const changedKeys = new Set([...Object.keys(orig), ...Object.keys(mod)]);
        for (const k of changedKeys) {
          const a = JSON.stringify(orig[k], null, 2);
          const b = JSON.stringify(mod[k], null, 2);
          if (a !== b) {
            wrap.appendChild(el("h3", { className: "mono", textContent: `Changed field: "${k}"` }));
            wrap.appendChild(
              el(
                "div",
                { className: "diff-grid" },
                el("div", { className: "diff-pane" }, el("div", { className: "pipeline-title", textContent: "Before (Client)" }), makeCodeBlock(a || "<omitted>")),
                el("div", { className: "diff-pane" }, el("div", { className: "pipeline-title", textContent: "After (Upstream)" }), makeCodeBlock(b || "<omitted>"))
              )
            );
          }
        }
      } catch {
        wrap.appendChild(makeCodeBlock(prettyJSON(ev.patched_body), "Patched Request Body", ev.patched_body));
      }
    }
    return wrap;
  }

  function buildHeadersSection(title, hdrs) {
    const box = el("div");
    box.appendChild(el("div", { className: "code-block-header" }, el("strong", { textContent: title })));
    if (!hdrs || Object.keys(hdrs).length === 0) {
      box.appendChild(el("p", { className: "muted", textContent: "None" }));
      return box;
    }
    const table = el("table", { className: "kv-table" });
    const tbody = el("tbody");
    for (const k of Object.keys(hdrs).sort()) {
      const v = hdrs[k];
      const valCell = el("td");
      if (v === "[REDACTED]") {
        valCell.appendChild(el("span", { className: "redacted-pill", textContent: "REDACTED" }));
      } else {
        valCell.textContent = v;
      }
      tbody.appendChild(el("tr", {}, el("td", { className: "kv-key", textContent: k }), valCell));
    }
    table.appendChild(tbody);
    box.appendChild(table);
    return box;
  }

  // --- Firehose Rendering ---
  function appendFirehoseEvent(ev) {
    state.firehose.push(ev);
    if (state.firehose.length > MAX_FIREHOSE) {
      state.firehose.shift();
    }
    document.getElementById("badge-firehose").textContent = String(state.firehose.length);
    if (state.view === "firehose") {
      renderFirehose();
    }
    if (state.view === "agent" && ev.session_id === state.selectedAgentId) {
      scheduleAgentDetailRefresh();
    }
  }

  function renderFirehose() {
    const feed = document.getElementById("firehose-feed");
    const q = state.fhSearch.trim().toLowerCase();
    clear(feed);

    const visible = state.firehose.filter((ev) => {
      if (ev.is_utility && !state.showUtility) return false;
      if (state.fhChannel !== "all") {
        if (state.fhChannel === "tool" && ev.channel !== "tool" && ev.channel !== "tool_result") return false;
        if (state.fhChannel !== "tool" && ev.channel !== state.fhChannel) return false;
      }
      if (!q) return true;
      return (
        (ev.text || "").toLowerCase().includes(q) ||
        (ev.label || "").toLowerCase().includes(q) ||
        (ev.channel || "").toLowerCase().includes(q)
      );
    });

    if (visible.length === 0) {
      feed.appendChild(el("div", { className: "empty-state", textContent: "Waiting for live agent events…" }));
      return;
    }

    const frag = document.createDocumentFragment();
    for (const ev of visible) {
      const tag = ev.channel && ev.channel !== "session" ? `[${ev.label}:${ev.channel}]` : `[${ev.label}]`;
      frag.appendChild(
        el(
          "div",
          { className: `fh-line fh-ch-${ev.channel || "io"}` },
          el("span", { className: "fh-time", textContent: fmtClock(ev.time) }),
          el("button", {
            type: "button",
            className: "fh-tag",
            dataset: { provider: ev.provider },
            textContent: tag,
            onClick: () => setView("agent", ev.session_id),
          }),
          el("span", { className: "fh-text", textContent: ev.text })
        )
      );
    }
    feed.appendChild(frag);
    if (state.fhAutoscroll) {
      feed.scrollTop = feed.scrollHeight;
    }
  }

  // --- Agent Inspector ---
  function scheduleAgentDetailRefresh() {
    if (state.pendingAgentRefresh) return;
    state.pendingAgentRefresh = setTimeout(() => {
      state.pendingAgentRefresh = null;
      if (state.view === "agent" && state.selectedAgentId) {
        fetchAgentDetail(state.selectedAgentId);
      }
    }, 380);
  }

  async function fetchAgentDetail(id) {
    try {
      const res = await fetch(`/api/sessions/${encodeURIComponent(id)}`);
      if (!res.ok) return;
      const data = await res.json();
      if (state.selectedAgentId !== id) return;
      const digest = JSON.stringify([
        data.agent.state,
        data.agent.paused,
        data.agent.model,
        data.agent.model_override,
        data.agent.reveal_thinking,
        data.agent.turns,
        data.agent.input_tokens,
        data.agent.output_tokens,
        data.thinking.length,
        data.io.length,
        data.trace_raw.length,
        (data.context.messages || []).length,
        data.context_xml.length,
      ]);
      const changed = digest !== state.agentDetailDigest;
      state.agentDetail = data;
      state.agentDetailDigest = digest;
      renderAgentHeader(data.agent);
      if (changed) {
        renderAgentPanels(data);
      }
    } catch {
      // Ignore transient network errors while reconnecting
    }
  }

  function renderAgentHeader(a) {
    const dot = document.getElementById("ag-provider-dot");
    dot.dataset.provider = a.provider;
    document.getElementById("ag-name").textContent = a.label;

    const st = document.getElementById("ag-state");
    st.dataset.state = a.state;
    st.textContent = a.state;

    document.getElementById("ag-model").textContent = a.model || "—";

    const mo = document.getElementById("ag-model-override");
    if (a.model_override) {
      mo.hidden = false;
      mo.textContent = `override: ${a.model_override}`;
    } else {
      mo.hidden = true;
    }

    const proc = document.getElementById("ag-proc");
    if (a.process || a.pid) {
      proc.hidden = false;
      proc.textContent = `${a.process || "proc"}:${a.pid || ""}`;
    } else {
      proc.hidden = true;
    }

    document.getElementById("ag-vfs-path").textContent = a.vfs_path;
    document.getElementById("ctl-hint").textContent = `echo "${a.paused ? "resume" : "pause"}" > ${a.vfs_path}/ctl`;

    const pauseBtn = document.getElementById("ctl-pause");
    pauseBtn.textContent = a.paused ? "Resume" : "Pause";
    pauseBtn.className = `btn btn-sm ${a.paused ? "btn-primary" : "btn-amber"}`;

    const revBtn = document.getElementById("ctl-reveal");
    revBtn.setAttribute("aria-pressed", a.reveal_thinking ? "true" : "false");
    revBtn.textContent = `Reveal Thinking: ${a.reveal_thinking ? "On" : "Off"}`;

    const cancelBtn = document.getElementById("ctl-cancel");
    cancelBtn.disabled = a.state !== "streaming";

    const metrics = document.getElementById("ag-metrics");
    clear(metrics);
    const items = [
      ["Turns", String(a.turns)],
      ["Input", fmtTokens(a.input_tokens)],
      ["Output", fmtTokens(a.output_tokens)],
    ];
    if (a.reasoning_tokens) items.push(["Reasoning", fmtTokens(a.reasoning_tokens)]);
    if (a.cache_read_tokens) items.push(["Cache Read", fmtTokens(a.cache_read_tokens)]);
    if (a.cache_write_tokens) items.push(["Cache Write", fmtTokens(a.cache_write_tokens)]);
    if (a.rate > 0.2) items.push(["Live Rate", `${a.rate.toFixed(1)} tok/s`]);

    for (const [k, v] of items) {
      metrics.appendChild(
        el("div", { className: "metric-box" }, el("span", { className: "metric-label", textContent: k }), el("span", { className: "metric-val", textContent: v }))
      );
    }
    metrics.appendChild(makeSparkline(a.hist));
  }

  function renderAgentPanels(detail) {
    renderContextPanel(detail);
    renderThinkingPanel(detail);
    renderTracePanel(detail);
    renderFilesPanel(detail);
    renderPromptPanel(detail);
  }

  function renderTextWithReminders(text) {
    const frag = document.createDocumentFragment();
    const segs = splitHarnessInjections(text);
    for (const seg of segs) {
      if (seg.kind === "reminder") {
        frag.appendChild(
          el(
            "details",
            { className: "disclosure disclosure-reminder" },
            el("summary", { textContent: `Harness Injection <${seg.tag}> (${fmtBytes(seg.text.length)})` }),
            el("div", { className: "disclosure-body" }, makeCodeBlock(seg.text, seg.tag, seg.text))
          )
        );
      } else {
        frag.appendChild(el("div", { className: "msg-text", textContent: seg.text }));
      }
    }
    return frag;
  }

  function renderContextPanel(detail) {
    const panel = document.getElementById("ag-panel-context");
    clear(panel);
    const wrap = el("div", { className: "panel-pad" });
    const ctx = detail.context || { messages: [] };

    if (detail.agent.last_error) {
      wrap.appendChild(el("div", { className: "banner banner-error", textContent: `Last error: ${detail.agent.last_error}` }));
    }

    if (ctx.system) {
      wrap.appendChild(
        el(
          "details",
          { className: "disclosure" },
          el("summary", { textContent: `System Prompt (${fmtBytes(ctx.system.length)} · ~${fmtTokens(Math.round(ctx.system.length / 4))} tokens)` }),
          el("div", { className: "disclosure-body" }, makeCodeBlock(ctx.system, "System Prompt", ctx.system))
        )
      );
    }

    const msgs = ctx.messages || [];
    if (msgs.length === 0) {
      wrap.appendChild(el("div", { className: "empty-state", textContent: "No messages recorded in context yet." }));
    } else {
      msgs.forEach((m, i) => {
        const body = el("div", { className: "msg-card-body" });
        for (const p of m.parts || []) {
          if (p.kind === "thinking") {
            body.appendChild(
              el(
                "details",
                { className: "disclosure disclosure-thinking", open: i >= msgs.length - 2 },
                el("summary", { textContent: `Chain-of-Thought / Thinking (${fmtBytes((p.text || "").length)})` }),
                el("div", { className: "disclosure-body" }, el("div", { className: "thinking-text", textContent: p.text || "" }))
              )
            );
          } else if (p.kind === "tool_call") {
            body.appendChild(
              el(
                "details",
                { className: "disclosure disclosure-tool", open: i >= msgs.length - 2 },
                el("summary", { textContent: `Tool Call: ${p.tool_name || "tool"}` }),
                el("div", { className: "disclosure-body" }, makeCodeBlock(prettyJSON(p.tool_input || ""), p.tool_id || "Arguments", p.tool_input || ""))
              )
            );
          } else if (p.kind === "tool_result") {
            body.appendChild(
              el(
                "details",
                { className: `disclosure ${p.is_error ? "disclosure-error" : ""}` },
                el("summary", { textContent: `Tool Result${p.is_error ? " (ERROR)" : ""} ${p.tool_id ? "· " + p.tool_id : ""} (${fmtBytes((p.tool_output || "").length)})` }),
                el("div", { className: "disclosure-body" }, makeCodeBlock(p.tool_output || "", "Output", p.tool_output || ""))
              )
            );
          } else if (p.text) {
            body.appendChild(renderTextWithReminders(p.text));
          }
        }
        const roleClass = m.role === "user" ? "msg-role-user" : m.role === "assistant" ? "msg-role-assistant" : "msg-role-system";
        wrap.appendChild(
          el(
            "article",
            { className: "msg-card" },
            el("div", { className: `msg-card-header ${roleClass}` }, el("span", { textContent: `${m.role}` }), el("span", { className: "mono muted", textContent: `#${m.index}` })),
            body
          )
        );
      });
    }
    panel.appendChild(wrap);
  }

  function renderThinkingPanel(detail) {
    const panel = document.getElementById("ag-panel-thinking");
    clear(panel);
    const wrap = el("div", { className: "panel-pad" });
    if (!detail.thinking || !detail.thinking.trim()) {
      wrap.appendChild(
        el(
          "div",
          { className: "empty-state" },
          el("p", { textContent: "No Chain-of-Thought captured for this agent yet." }),
          el("p", { className: "muted", textContent: "Many frontier models omit readable reasoning unless requested via reveal-thinking." }),
          !detail.agent.reveal_thinking
            ? el("button", {
                type: "button",
                className: "btn btn-primary btn-sm",
                textContent: "Enable reveal-thinking on next turn",
                onClick: () => sendCtl(detail.agent.id, "reveal-thinking on"),
              })
            : null
        )
      );
    } else {
      wrap.appendChild(makeCodeBlock(detail.thinking, `${detail.agent.vfs_path}/thinking`, detail.thinking));
    }
    panel.appendChild(wrap);
  }

  function renderTracePanel(detail) {
    const panel = document.getElementById("ag-panel-trace");
    clear(panel);
    const wrap = el("div", { className: "panel-pad" });
    const entries = detail.trace_entries || [];

    wrap.appendChild(
      el(
        "div",
        { className: "code-block-header" },
        el("span", { textContent: `${entries.length} trace events in ${detail.agent.vfs_path}/trace` }),
        el("button", {
          type: "button",
          className: "btn btn-ghost btn-xs",
          textContent: state.traceRawMode ? "Structured View" : "Raw Log",
          onClick: () => {
            state.traceRawMode = !state.traceRawMode;
            renderTracePanel(detail);
          },
        })
      )
    );

    if (entries.length === 0) {
      wrap.appendChild(el("div", { className: "empty-state", textContent: "Trace file is empty." }));
      panel.appendChild(wrap);
      return;
    }

    if (state.traceRawMode) {
      wrap.appendChild(makeCodeBlock(detail.trace_raw, "Raw trace", detail.trace_raw));
      panel.appendChild(wrap);
      return;
    }

    const table = el("table", { className: "data-table" });
    table.appendChild(
      el("thead", {}, el("tr", {}, el("th", { textContent: "Time" }), el("th", { textContent: "Event" }), el("th", { textContent: "Details" })))
    );
    const tbody = el("tbody");
    for (const e of entries.slice().reverse()) {
      let cls = "chip-muted";
      if (e.kind === "REQ" || e.kind === "DIRECT_REQ") cls = "chip-sky";
      else if (e.kind === "PATCH" || e.kind === "HOLD" || e.kind === "CTL") cls = "chip-amber";
      else if (e.kind === "RESP") cls = "chip-emerald";
      else if (e.kind === "TOOL_CALL") cls = "chip-violet";
      else if (e.kind === "ERROR" || e.kind === "UPSTREAM_ERR") cls = "chip-red";

      tbody.appendChild(
        el(
          "tr",
          {},
          el("td", { className: "mono muted", textContent: fmtClock(e.time) }),
          el("td", {}, el("span", { className: `chip mono ${cls}`, textContent: e.kind })),
          el("td", { className: "mono", textContent: e.detail || e.raw })
        )
      );
    }
    table.appendChild(tbody);
    wrap.appendChild(table);
    panel.appendChild(wrap);
  }

  function renderFilesPanel(detail) {
    const panel = document.getElementById("ag-panel-files");
    clear(panel);
    const wrap = el("div", { className: "panel-pad" });

    const grid = el("div", { className: "vfs-grid" });
    const list = el("div", { className: "vfs-list" });
    const preview = el("div", { className: "vfs-preview-card" });

    const fileContents = {
      status: detail.status_raw,
      ctl: detail.ctl_raw,
      thinking: detail.thinking || "(empty — enable reveal-thinking to stream CoT)",
      io: detail.io || "(empty)",
      trace: detail.trace_raw || "(empty)",
      context: JSON.stringify(detail.context, null, 2),
      "context.xml": detail.context_xml || "(empty)",
      "thinking.pipe": `# 0ms XNU named FIFO — stream this turn's reasoning to stdout + file:\ntee -a thinking.log < ${detail.agent.vfs_path}/thinking.pipe`,
      "io.pipe": `# 0ms XNU named FIFO — stream this turn's assistant reply:\ncat ${detail.agent.vfs_path}/io.pipe`,
      "in.pipe": `# 0ms XNU named FIFO — pipe input until EOF to run 1 turn:\ncat prompt.txt > ${detail.agent.vfs_path}/in.pipe`,
    };

    const drawPreview = (fileName) => {
      state.selectedVfsFile = fileName;
      clear(preview);
      const meta = (detail.files || []).find((f) => f.name === fileName) || { name: fileName, path: `${detail.agent.vfs_path}/${fileName}`, description: "" };
      const shellCmd = meta.is_pipe ? `cat ${meta.path}` : `cat ${meta.path}`;
      preview.appendChild(
        el(
          "div",
          { className: "inspector-title-row" },
          el("code", { className: "wi-endpoint", textContent: meta.path }),
          el("button", {
            type: "button",
            className: "btn btn-ghost btn-xs",
            textContent: "Copy shell cmd",
            onClick: () => copyText(shellCmd, `Copied: ${shellCmd}`),
          })
        )
      );
      preview.appendChild(el("p", { className: "muted", textContent: meta.description }));
      preview.appendChild(makeCodeBlock(fileContents[fileName] || "", `${meta.mode || ""} · ${meta.is_pipe ? "FIFO" : fmtBytes(meta.size)}`, fileContents[fileName] || ""));
    };

    for (const f of detail.files || []) {
      const btn = el(
        "button",
        {
          type: "button",
          className: "vfs-file-btn",
          "aria-current": state.selectedVfsFile === f.name ? "true" : "false",
          onClick: () => {
            for (const sib of list.querySelectorAll(".vfs-file-btn")) sib.setAttribute("aria-current", "false");
            btn.setAttribute("aria-current", "true");
            drawPreview(f.name);
          },
        },
        el("span", { className: "vfs-mode", textContent: f.mode }),
        el("span", { className: "vfs-name", textContent: f.name }),
        el("span", { className: "vfs-size", textContent: f.is_pipe ? "FIFO" : fmtBytes(f.size) })
      );
      list.appendChild(btn);
    }

    drawPreview(state.selectedVfsFile || "status");
    grid.appendChild(list);
    grid.appendChild(preview);
    wrap.appendChild(grid);
    panel.appendChild(wrap);
  }

  function renderPromptPanel(detail) {
    const panel = document.getElementById("ag-panel-prompt");
    clear(panel);
    const wrap = el("div", { className: "panel-pad" });

    const ta = el("textarea", {
      className: "input",
      rows: "4",
      placeholder: `Write a prompt to ${detail.agent.vfs_path}/io…`,
    });
    const sendBtn = el("button", {
      type: "button",
      className: "btn btn-primary",
      textContent: "Write to io",
      onClick: async () => {
        const prompt = ta.value.trim();
        if (!prompt) return;
        sendBtn.disabled = true;
        try {
          const res = await fetch(`/api/sessions/${encodeURIComponent(detail.agent.id)}/prompt`, {
            method: "POST",
            headers: { "Content-Type": "application/json" },
            body: JSON.stringify({ prompt }),
          });
          if (!res.ok) throw new Error(await res.text());
          ta.value = "";
          toast(`Dispatched prompt to ${detail.agent.label}/io`, "ok");
          scheduleAgentDetailRefresh();
        } catch (err) {
          toast(`Failed: ${err.message}`, "err");
        } finally {
          sendBtn.disabled = false;
        }
      },
    });

    wrap.appendChild(
      el(
        "p",
        { className: "muted" },
        "Equivalent to ",
        el("code", { textContent: `echo "..." > ${detail.agent.vfs_path}/io` }),
        ". Uses your provider API key or ~/.agt/auth.json."
      )
    );
    wrap.appendChild(ta);
    wrap.appendChild(el("div", { className: "modal-footer" }, sendBtn));
    if (detail.io && detail.io.trim()) {
      wrap.appendChild(makeCodeBlock(detail.io, "Accumulated io output", detail.io));
    }
    panel.appendChild(wrap);
  }

  // --- Control Plane Actions ---
  async function sendCtl(id, command) {
    try {
      const res = await fetch(`/api/sessions/${encodeURIComponent(id)}/ctl`, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({ command }),
      });
      if (!res.ok) throw new Error(await res.text());
      toast(`ctl: ${command}`, "ok");
      fetchAgentDetail(id);
    } catch (err) {
      toast(`ctl failed: ${err.message}`, "err");
    }
  }

  // --- Tab Switching + Keyboard Navigation ---
  function wireTablist(listEl, onSelect) {
    const tabs = Array.from(listEl.querySelectorAll('[role="tab"]'));
    const activate = (tab) => {
      for (const t of tabs) {
        t.setAttribute("aria-selected", t === tab ? "true" : "false");
        t.tabIndex = t === tab ? 0 : -1;
      }
      tab.scrollIntoView({ block: "nearest", inline: "nearest" });
      onSelect(tab);
    };
    tabs.forEach((t, idx) => {
      t.tabIndex = t.getAttribute("aria-selected") === "true" ? 0 : -1;
      t.addEventListener("click", () => activate(t));
      t.addEventListener("keydown", (e) => {
        let next = -1;
        if (e.key === "ArrowRight") next = (idx + 1) % tabs.length;
        else if (e.key === "ArrowLeft") next = (idx - 1 + tabs.length) % tabs.length;
        else if (e.key === "Home") next = 0;
        else if (e.key === "End") next = tabs.length - 1;
        if (next >= 0) {
          e.preventDefault();
          tabs[next].focus();
          activate(tabs[next]);
        }
      });
    });
  }

  // --- Dialog Light-Dismiss Fallback (for Safari without closedby) ---
  function installDialogFallback() {
    if ("closedBy" in HTMLDialogElement.prototype) return;
    const outside = (e, dialog) => {
      const r = dialog.getBoundingClientRect();
      return e.clientX < r.left || e.clientX > r.right || e.clientY < r.top || e.clientY > r.bottom;
    };
    for (const dialog of document.querySelectorAll('dialog[closedby="any"]')) {
      let pressedOutside = false;
      dialog.addEventListener("pointerdown", (e) => {
        pressedOutside = outside(e, dialog);
      });
      dialog.addEventListener("pointerup", (e) => {
        if (pressedOutside && outside(e, dialog)) dialog.close();
      });
    }
  }

  // --- SSE Connection ---
  function connectSSE() {
    const es = new EventSource("/api/events");
    es.addEventListener("snapshot", (e) => {
      try {
        renderSnapshot(JSON.parse(e.data));
      } catch {}
    });
    es.addEventListener("wire_snapshot", (e) => {
      try {
        const data = JSON.parse(e.data);
        state.wireEvents = Array.isArray(data.events) ? data.events : [];
        state.wireStats = data.stats || null;
        state.wireSynthetic = Boolean(data.synthetic);
        document.getElementById("badge-wire").textContent = String(state.wireEvents.length);
        if (state.view === "wire") {
          renderWirePipeline();
          if (!state.selectedWireId && !state.inspectorDismissed && state.wireEvents.length > 0) {
            const latestMitm = state.wireEvents.slice().reverse().find((w) => w.kind === "mitm") || state.wireEvents[state.wireEvents.length - 1];
            if (latestMitm) state.selectedWireId = latestMitm.id;
          }
          renderWireTable();
          if (state.selectedWireId) {
            const found = state.wireEvents.find((w) => w.id === state.selectedWireId);
            if (found) renderWireInspector(found);
          }
        }
      } catch {}
    });
    es.addEventListener("wire", (e) => {
      try {
        state.wireSynthetic = false;
        upsertWireEvent(JSON.parse(e.data));
      } catch {}
    });
    es.addEventListener("firehose", (e) => {
      try {
        appendFirehoseEvent(JSON.parse(e.data));
      } catch {}
    });
    es.onerror = () => {
      const pill = document.getElementById("conn-pill");
      pill.dataset.state = "connecting";
      document.getElementById("conn-label").textContent = "Reconnecting…";
    };
  }

  // --- Initialization ---
  function init() {
    installDialogFallback();

    // Theme & Stage Zoom
    const savedTheme = localStorage.getItem("agt-ui-theme") || "dark";
    const applyTheme = (theme) => {
      document.documentElement.dataset.theme = theme;
      document.getElementById("btn-theme").textContent = theme === "dark" ? "Light" : "Dark";
      localStorage.setItem("agt-ui-theme", theme);
    };
    applyTheme(savedTheme);
    document.getElementById("btn-theme").addEventListener("click", () => {
      applyTheme(document.documentElement.dataset.theme === "dark" ? "light" : "dark");
    });

    document.getElementById("btn-stage-zoom").addEventListener("click", (e) => {
      const large = document.documentElement.dataset.stage !== "large";
      document.documentElement.dataset.stage = large ? "large" : "normal";
      e.currentTarget.setAttribute("aria-pressed", large ? "true" : "false");
    });

    document.getElementById("btn-toggle-utility").addEventListener("click", (e) => {
      state.showUtility = !state.showUtility;
      e.currentTarget.setAttribute("aria-pressed", state.showUtility ? "true" : "false");
      e.currentTarget.textContent = `Utility: ${state.showUtility ? "On" : "Off"}`;
      if (state.snapshot) renderSnapshot(state.snapshot);
      if (state.view === "firehose") renderFirehose();
    });

    // Primary Navigation
    document.getElementById("nav-wire").addEventListener("click", () => setView("wire"));
    document.getElementById("nav-firehose").addEventListener("click", () => setView("firehose"));

    // Sidebar Agent Filter
    document.getElementById("agent-filter").addEventListener("input", (e) => {
      state.agentFilter = e.target.value;
      renderAgentList();
    });

    // Wire Filters
    for (const pill of document.querySelectorAll("[data-wire-filter]")) {
      pill.addEventListener("click", () => {
        state.wireFilter = pill.dataset.wireFilter;
        for (const p of document.querySelectorAll("[data-wire-filter]")) {
          p.setAttribute("aria-pressed", p === pill ? "true" : "false");
        }
        renderWireTable();
      });
    }
    document.getElementById("wire-search").addEventListener("input", (e) => {
      state.wireSearch = e.target.value;
      renderWireTable();
    });
    document.getElementById("wi-close").addEventListener("click", () => {
      state.selectedWireId = null;
      state.inspectorDismissed = true;
      document.getElementById("wire-inspector-empty").hidden = false;
      document.getElementById("wire-inspector-body").hidden = true;
      renderWireTable();
    });

    // Wire Inspector Tabs
    wireTablist(document.getElementById("wi-tablist"), (tab) => {
      state.wiTab = tab.dataset.wiTab;
      for (const name of ["parsed", "json", "diff", "headers", "response"]) {
        document.getElementById(`wi-panel-${name}`).hidden = name !== state.wiTab;
      }
    });

    // Agent Inspector Tabs
    wireTablist(document.getElementById("ag-tablist"), (tab) => {
      state.agTab = tab.dataset.agTab;
      for (const name of ["context", "thinking", "trace", "files", "prompt"]) {
        document.getElementById(`ag-panel-${name}`).hidden = name !== state.agTab;
      }
    });

    // Firehose Filters
    for (const pill of document.querySelectorAll("[data-fh-ch]")) {
      pill.addEventListener("click", () => {
        state.fhChannel = pill.dataset.fhCh;
        for (const p of document.querySelectorAll("[data-fh-ch]")) {
          p.setAttribute("aria-pressed", p === pill ? "true" : "false");
        }
        renderFirehose();
      });
    }
    document.getElementById("fh-search").addEventListener("input", (e) => {
      state.fhSearch = e.target.value;
      renderFirehose();
    });
    document.getElementById("btn-fh-autoscroll").addEventListener("click", (e) => {
      state.fhAutoscroll = !state.fhAutoscroll;
      e.currentTarget.setAttribute("aria-pressed", state.fhAutoscroll ? "true" : "false");
      e.currentTarget.textContent = `Auto-follow: ${state.fhAutoscroll ? "On" : "Off"}`;
    });
    document.getElementById("btn-fh-clear").addEventListener("click", () => {
      state.firehose = [];
      document.getElementById("badge-firehose").textContent = "0";
      renderFirehose();
    });

    // Agent Control Plane Buttons + Live Shell Command Hints
    const setHint = (cmd) => {
      const a = state.agentDetail?.agent;
      if (!a) return;
      document.getElementById("ctl-hint").textContent = cmd.replaceAll("$PATH", a.vfs_path).replaceAll("$LABEL", a.label);
    };

    const btnPause = document.getElementById("ctl-pause");
    btnPause.addEventListener("mouseenter", () => setHint(`echo "${state.agentDetail?.agent.paused ? "resume" : "pause"}" > $PATH/ctl`));
    btnPause.addEventListener("click", () => {
      const a = state.agentDetail?.agent;
      if (a) sendCtl(a.id, a.paused ? "resume" : "pause");
    });

    const btnCancel = document.getElementById("ctl-cancel");
    btnCancel.addEventListener("mouseenter", () => setHint('echo "cancel" > $PATH/ctl'));
    btnCancel.addEventListener("click", () => {
      if (state.selectedAgentId) sendCtl(state.selectedAgentId, "cancel");
    });

    const btnReveal = document.getElementById("ctl-reveal");
    btnReveal.addEventListener("mouseenter", () => setHint(`echo "reveal-thinking ${state.agentDetail?.agent.reveal_thinking ? "off" : "on"}" > $PATH/ctl`));
    btnReveal.addEventListener("click", () => {
      const a = state.agentDetail?.agent;
      if (a) sendCtl(a.id, a.reveal_thinking ? "reveal-thinking off" : "reveal-thinking on");
    });

    document.getElementById("btn-copy-vfs").addEventListener("click", () => {
      const p = state.agentDetail?.agent?.vfs_path;
      if (p) copyText(p, `Copied ${p}`);
    });

    // Dialogs: Spawn
    const dlgSpawn = document.getElementById("dlg-spawn");
    document.getElementById("btn-open-spawn").addEventListener("click", () => {
      document.getElementById("spawn-name").value = "";
      document.getElementById("spawn-model").value = "";
      document.getElementById("spawn-system").value = "";
      dlgSpawn.showModal();
    });
    dlgSpawn.addEventListener("close", async () => {
      const val = dlgSpawn.returnValue;
      dlgSpawn.returnValue = "";
      if (val !== "confirm") return;
      const payload = {
        provider: document.getElementById("spawn-provider").value,
        name: document.getElementById("spawn-name").value.trim(),
        model: document.getElementById("spawn-model").value.trim(),
        system: document.getElementById("spawn-system").value.trim(),
      };
      if (!payload.name) return;
      try {
        const res = await fetch("/api/spawn", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify(payload),
        });
        if (!res.ok) throw new Error(await res.text());
        const info = await res.json();
        toast(`Spawned ${info.slug}`, "ok");
        setView("agent", info.id);
      } catch (err) {
        toast(`Spawn failed: ${err.message}`, "err");
      }
    });

    // Dialogs: Swap Model
    const dlgModel = document.getElementById("dlg-model");
    const btnModel = document.getElementById("ctl-model");
    btnModel.addEventListener("mouseenter", () => setHint('echo "model <id>" > $PATH/ctl'));
    btnModel.addEventListener("click", () => {
      const a = state.agentDetail?.agent;
      if (!a) return;
      document.getElementById("input-model-override").value = a.model_override || a.model || "";
      dlgModel.showModal();
    });
    dlgModel.addEventListener("close", () => {
      const val = dlgModel.returnValue;
      dlgModel.returnValue = "";
      if (!state.selectedAgentId) return;
      if (val === "reset") {
        sendCtl(state.selectedAgentId, "model reset");
      } else if (val === "confirm") {
        const m = document.getElementById("input-model-override").value.trim();
        if (m) sendCtl(state.selectedAgentId, `model ${m}`);
      }
    });

    // Dialogs: System Prompt
    const dlgSys = document.getElementById("dlg-system");
    const btnSys = document.getElementById("ctl-system");
    btnSys.addEventListener("mouseenter", () => setHint('echo "system <prompt>" > $PATH/ctl'));
    btnSys.addEventListener("click", () => {
      document.getElementById("input-system-override").value = "";
      dlgSys.showModal();
    });
    dlgSys.addEventListener("close", () => {
      const val = dlgSys.returnValue;
      dlgSys.returnValue = "";
      if (!state.selectedAgentId) return;
      if (val === "reset") {
        sendCtl(state.selectedAgentId, "system reset");
      } else if (val === "confirm") {
        const s = document.getElementById("input-system-override").value.trim();
        if (s) sendCtl(state.selectedAgentId, `system ${s}`);
      }
    });

    // Dialogs: Kill
    const dlgKill = document.getElementById("dlg-kill");
    const btnKill = document.getElementById("ctl-kill");
    btnKill.addEventListener("mouseenter", () => setHint("agt kill $LABEL"));
    btnKill.addEventListener("click", () => {
      const a = state.agentDetail?.agent;
      if (!a) return;
      document.getElementById("dlg-kill-desc").textContent = `Cancels any in-flight turn for ${a.label}, rejects parked requests, and removes ${a.vfs_path}.`;
      dlgKill.showModal();
    });
    dlgKill.addEventListener("close", async () => {
      const val = dlgKill.returnValue;
      dlgKill.returnValue = "";
      if (val !== "confirm" || !state.selectedAgentId) return;
      try {
        const res = await fetch("/api/kill", {
          method: "POST",
          headers: { "Content-Type": "application/json" },
          body: JSON.stringify({ target: state.selectedAgentId }),
        });
        if (!res.ok) throw new Error(await res.text());
        toast("Agent killed", "ok");
        state.selectedAgentId = null;
        setView("wire");
      } catch (err) {
        toast(`Kill failed: ${err.message}`, "err");
      }
    });

    connectSSE();
  }

  document.addEventListener("DOMContentLoaded", init);
})();
