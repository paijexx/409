(() => {
  const DATA = window.CASE_DATA;
  const MQTT_URL = "wss://broker.emqx.io:8084/mqtt";

  const state = {
    room: "409-TRZ",
    role: "investigator",
    filter: "all",
    search: "",
    sharedByMe: new Set(),
    receivedFromPartner: new Set(),
    boardCards: [],
    boardLinks: [],
    linkMode: false,
    linkFirstId: null,
    activeModalId: null,
    attempts: 0,
    ws: null,
    bc: null,
    seenIds: new Set(),
    pingTimer: null,
    reconnectTimer: null,
    lastPartnerSeen: 0
  };

  const $ = (id) => document.getElementById(id);
  const roleLabel = (r) => (r === "investigator" ? "СЛЕДОВАТЕЛЬ" : "ОПЕР");
  const partnerRole = () => (state.role === "investigator" ? "operative" : "investigator");

  // ========== LOBBY ==========
  document.querySelectorAll(".role-card").forEach(card => {
    card.addEventListener("click", () => {
      document.querySelectorAll(".role-card").forEach(c => c.classList.remove("selected"));
      card.classList.add("selected");
      state.role = card.dataset.role;
    });
  });

  $("enterHqBtn").addEventListener("click", () => {
    const cleanRoom = ($("roomInput").value.trim() || "409-TRZ").replace(/[^a-zA-Z0-9_-]/g, "").toUpperCase();
    state.room = cleanRoom || "409-TRZ";
    $("lobbyOverlay").classList.add("hidden");
    $("roleBadge").textContent = `${roleLabel(state.role)} // ${state.room}`;
    initSession();
  });

  $("switchRoleBtn").addEventListener("click", () => {
    $("lobbyOverlay").classList.remove("hidden");
  });

  // ========== TABS ==========
  document.querySelectorAll(".nav-tab").forEach(btn => {
    btn.addEventListener("click", () => {
      document.querySelectorAll(".nav-tab").forEach(b => b.classList.remove("active"));
      document.querySelectorAll(".view-section").forEach(s => s.classList.remove("active"));
      btn.classList.add("active");
      $(`tab-${btn.dataset.tab}`).classList.add("active");
      if (btn.dataset.tab === "board") {
        resizeBoardCanvas();
        drawBoardLinks();
      }
    });
  });

  // ========== MINIMAL ZERO-DEPENDENCY MQTT 3.1.1 OVER WEBSOCKET ==========
  const enc = new TextEncoder();
  const dec = new TextDecoder();

  function encodeVarInt(len) {
    const out = [];
    do {
      let b = len % 128;
      len = Math.floor(len / 128);
      if (len > 0) b |= 128;
      out.push(b);
    } while (len > 0);
    return out;
  }

  function encodeStr(str) {
    const bytes = enc.encode(str);
    return [(bytes.length >> 8) & 0xff, bytes.length & 0xff, ...bytes];
  }

  function mqttConnectPacket(clientId) {
    const varHeader = [0x00, 0x04, 0x4d, 0x51, 0x54, 0x54, 0x04, 0x02, 0x00, 0x3c];
    const payload = encodeStr(clientId);
    const body = [...varHeader, ...payload];
    return new Uint8Array([0x10, ...encodeVarInt(body.length), ...body]);
  }

  function mqttSubscribePacket(topic) {
    const body = [0x00, 0x01, ...encodeStr(topic), 0x00];
    return new Uint8Array([0x82, ...encodeVarInt(body.length), ...body]);
  }

  function mqttPublishPacket(topic, text) {
    const topicBytes = encodeStr(topic);
    const payloadBytes = enc.encode(text);
    const len = topicBytes.length + payloadBytes.length;
    const header = [0x30, ...encodeVarInt(len), ...topicBytes];
    const out = new Uint8Array(header.length + payloadBytes.length);
    out.set(header, 0);
    out.set(payloadBytes, header.length);
    return out;
  }

  function parseMqttBuffer(buf, onPublish) {
    let i = 0;
    while (i < buf.length) {
      const type = buf[i] & 0xf0;
      let mult = 1, remLen = 0, pos = i + 1;
      let b = 0;
      do {
        if (pos >= buf.length) return;
        b = buf[pos++];
        remLen += (b & 127) * mult;
        mult *= 128;
      } while ((b & 128) !== 0);
      const next = pos + remLen;
      if (next > buf.length) return;

      if (type === 0x30) {
        const qos = (buf[i] & 0x06) >> 1;
        const tLen = (buf[pos] << 8) | buf[pos + 1];
        let pStart = pos + 2 + tLen;
        if (qos > 0) pStart += 2;
        const msgStr = dec.decode(buf.subarray(pStart, next));
        onPublish(msgStr);
      }
      i = next;
    }
  }

  // ========== NETWORKING ==========
  function getTopic() {
    return `delo409p/trz/room/${state.room.toLowerCase()}`;
  }

  function setConnStatus(online, text) {
    const pill = $("connPill");
    pill.className = "conn-pill " + (online ? "online" : "waiting");
    $("connText").textContent = text;
  }

  function initNetwork() {
    if (state.bc) state.bc.close();
    if (state.ws) { try { state.ws.close(); } catch (_) {} }
    if (state.pingTimer) clearInterval(state.pingTimer);
    if (state.reconnectTimer) clearTimeout(state.reconnectTimer);

    // Local tab sync
    state.bc = new BroadcastChannel(`delo409p_${state.room}`);
    state.bc.onmessage = (ev) => {
      if (ev.data && ev.data._sender !== state.role) handleIncoming(ev.data);
    };

    connectWs();
  }

  function connectWs() {
    if (state.ws && (state.ws.readyState === WebSocket.OPEN || state.ws.readyState === WebSocket.CONNECTING)) return;
    setConnStatus(false, "ПОДКЛЮЧЕНИЕ...");

    try {
      const ws = new WebSocket(MQTT_URL, ["mqtt"]);
      ws.binaryType = "arraybuffer";
      state.ws = ws;

      ws.onopen = () => {
        const cid = `d409_${state.role}_${Math.random().toString(36).slice(2, 8)}`;
        ws.send(mqttConnectPacket(cid));
        setTimeout(() => {
          if (ws.readyState !== WebSocket.OPEN) return;
          ws.send(mqttSubscribePacket(getTopic()));
          setConnStatus(false, `КАНАЛ ОТКРЫТ // ЖДЁМ ${roleLabel(partnerRole())}`);
          pushRadio("sys", `WSS-канал «${state.room}» активен. Ждём напарника (${roleLabel(partnerRole())})...`);
          sendPacket({ type: "HELLO" });
        }, 180);

        if (state.pingTimer) clearInterval(state.pingTimer);
        state.pingTimer = setInterval(() => {
          if (ws.readyState === WebSocket.OPEN) {
            ws.send(new Uint8Array([0xc0, 0x00])); // MQTT PINGREQ
            sendPacket({ type: "PING" });
          }
          if (state.lastPartnerSeen && Date.now() - state.lastPartnerSeen > 28000) {
            setConnStatus(false, `ЖДЁМ ${roleLabel(partnerRole())}`);
          }
        }, 10000);
      };

      ws.onmessage = (ev) => {
        const bytes = new Uint8Array(ev.data);
        parseMqttBuffer(bytes, (text) => {
          try {
            const payload = JSON.parse(text);
            if (!payload || payload._sender === state.role) return;
            handleIncoming(payload);
          } catch (_) {}
        });
      };

      ws.onerror = () => {
        pushRadio("sys", "Ошибка WSS-канала. Пробую переподключиться...");
      };

      ws.onclose = () => {
        setConnStatus(false, "ПЕРЕПОДКЛЮЧЕНИЕ...");
        if (state.pingTimer) clearInterval(state.pingTimer);
        state.reconnectTimer = setTimeout(connectWs, 3500);
      };
    } catch (err) {
      setConnStatus(false, "ОШИБКА СЕТИ");
      pushRadio("sys", `Не удалось открыть канал: ${err.message}`);
    }
  }

  function sendPacket(payload) {
    const msgId = `${state.role}_${Date.now()}_${Math.random().toString(36).slice(2, 7)}`;
    const msg = { ...payload, _id: msgId, _sender: state.role, _ts: Date.now() };
    state.seenIds.add(msgId);

    if (state.bc) {
      try { state.bc.postMessage(msg); } catch (_) {}
    }

    if (state.ws && state.ws.readyState === WebSocket.OPEN) {
      try {
        state.ws.send(mqttPublishPacket(getTopic(), JSON.stringify(msg)));
      } catch (_) {}
    }
  }

  function handleIncoming(msg) {
    if (!msg || !msg.type) return;
    if (msg._id && state.seenIds.has(msg._id)) return;
    if (msg._id) state.seenIds.add(msg._id);

    const wasOffline = !state.lastPartnerSeen || (Date.now() - state.lastPartnerSeen > 28000);
    state.lastPartnerSeen = Date.now();
    setConnStatus(true, `${roleLabel(partnerRole())} В СЕТИ`);

    if (wasOffline) {
      pushRadio("sys", `Напарник (${roleLabel(partnerRole())}) на связи!`);
    }

    if (msg.type === "HELLO") {
      sendPacket({
        type: "SYNC_STATE",
        shared: [...state.sharedByMe],
        boardCards: state.boardCards,
        boardLinks: state.boardLinks
      });
    } else if (msg.type === "PING") {
      // presence updated
    } else if (msg.type === "CHAT") {
      pushRadio("partner", msg.text, roleLabel(msg._sender));
    } else if (msg.type === "SHARE_EVIDENCE") {
      if (!state.receivedFromPartner.has(msg.id)) {
        state.receivedFromPartner.add(msg.id);
        const item = DATA.evidence.find(e => e.id === msg.id);
        pushRadio("transfer", `Получена улика от напарника: [${item?.code || msg.id}] ${item?.title || ""}`);
        renderEvidence();
      }
    } else if (msg.type === "BOARD_UPDATE") {
      state.boardCards = msg.boardCards || [];
      state.boardLinks = msg.boardLinks || [];
      renderBoard();
    } else if (msg.type === "SYNC_STATE") {
      let added = false;
      (msg.shared || []).forEach(id => {
        if (!state.receivedFromPartner.has(id)) {
          state.receivedFromPartner.add(id);
          added = true;
        }
      });
      if (msg.boardCards && msg.boardCards.length > state.boardCards.length) {
        state.boardCards = msg.boardCards;
        state.boardLinks = msg.boardLinks || [];
        renderBoard();
      }
      if (added) renderEvidence();
    }
  }

  // Manual code-packet fallback
  $("manualSyncBtn").addEventListener("click", () => {
    const outCode = btoa(unescape(encodeURIComponent(JSON.stringify({
      shared: [...state.sharedByMe],
      boardCards: state.boardCards,
      boardLinks: state.boardLinks
    }))));
    const input = prompt(
      "РУЧНОЙ ОБМЕН ПАКЕТОМ (запасной вариант):\n\n1) Скопируйте ваш код и отправьте напарнику:\n" + outCode + "\n\n2) Или вставьте код от напарника ниже и нажмите ОК:",
      ""
    );
    if (input && input.trim()) {
      try {
        const parsed = JSON.parse(decodeURIComponent(escape(atob(input.trim()))));
        handleIncoming({ type: "SYNC_STATE", ...parsed });
        pushRadio("sys", "Пакет улик от напарника успешно импортирован.");
      } catch (_) {
        alert("Не удалось прочитать код-пакет. Проверьте, что скопировали строку целиком.");
      }
    }
  });

  // ========== RADIO CHAT ==========
  function pushRadio(kind, text, author = "") {
    const feed = $("radioFeed");
    const div = document.createElement("div");
    div.className = "msg " + (kind === "sys" ? "sys" : kind === "transfer" ? "transfer" : "");
    const time = new Date().toLocaleTimeString("ru-RU", { hour: "2-digit", minute: "2-digit" });
    if (kind === "sys") {
      div.textContent = `[${time}] ${text}`;
    } else {
      div.innerHTML = `<div class="msg-meta"><span>${author || (kind === "me" ? "ВЫ" : "ПЕРЕДАЧА")}</span><span>${time}</span></div><div>${escapeHtml(text)}</div>`;
    }
    feed.appendChild(div);
    feed.scrollTop = feed.scrollHeight;
  }

  function sendChat() {
    const text = $("chatInput").value.trim();
    if (!text) return;
    $("chatInput").value = "";
    pushRadio("me", text, `ВЫ (${roleLabel(state.role)})`);
    sendPacket({ type: "CHAT", text });
  }
  $("chatSendBtn").addEventListener("click", sendChat);
  $("chatInput").addEventListener("keydown", (e) => { if (e.key === "Enter") sendChat(); });

  // ========== EVIDENCE LIST & INSPECTOR ==========
  function getVisibleEvidence() {
    return DATA.evidence.filter(ev => {
      const isMine = ev.owner === state.role;
      const isRec = state.receivedFromPartner.has(ev.id);
      if (!isMine && !isRec) return false;
      if (state.filter === "mine" && !isMine) return false;
      if (state.filter === "received" && !isRec) return false;
      if (state.search) {
        const q = state.search.toLowerCase();
        const hay = `${ev.code} ${ev.title} ${ev.category} ${ev.summary} ${ev.details.join(" ")}`.toLowerCase();
        if (!hay.includes(q)) return false;
      }
      return true;
    });
  }

  function renderEvidence() {
    const grid = $("evidenceGrid");
    const items = getVisibleEvidence();
    if (!items.length) {
      grid.innerHTML = `<div style="color:var(--muted); font-size:13.5px;">Материалы по выбранному фильтру отсутствуют.</div>`;
      return;
    }
    grid.innerHTML = items.map(ev => {
      const isMine = ev.owner === state.role;
      const isShared = state.sharedByMe.has(ev.id);
      const isRec = state.receivedFromPartner.has(ev.id);
      const badge = isRec
        ? `<span class="ev-badge received">ОТ НАПАРНИКА</span>`
        : isShared
          ? `<span class="ev-badge shared">ПЕРЕДАНО</span>`
          : "";
      return `
        <article class="ev-card" data-id="${ev.id}">
          <div class="ev-thumb-wrap">
            <img class="ev-thumb" src="${ev.image}" alt="${escapeHtml(ev.title)}" loading="lazy" />
            <span class="ev-code">${ev.code}</span>
            ${badge}
          </div>
          <div class="ev-body">
            <div class="ev-meta"><span>${ev.category}</span><span>${ev.date}</span></div>
            <div class="ev-title">${escapeHtml(ev.title)}</div>
            <div class="ev-summary">${escapeHtml(ev.summary)}</div>
            <div class="ev-actions">
              <button class="btn-open" data-id="${ev.id}">Изучить</button>
              ${isMine ? `<button class="btn-share ${isShared ? "ghost" : "primary"}" data-id="${ev.id}">${isShared ? "Передано" : "Передать"}</button>` : ""}
              <button class="btn-pin amber" data-id="${ev.id}">На доску</button>
            </div>
          </div>
        </article>
      `;
    }).join("");

    grid.querySelectorAll(".ev-card").forEach(card => {
      card.addEventListener("click", (e) => {
        if (e.target.closest("button")) return;
        openInspector(card.dataset.id);
      });
    });
    grid.querySelectorAll(".btn-open").forEach(b => b.addEventListener("click", () => openInspector(b.dataset.id)));
    grid.querySelectorAll(".btn-share").forEach(b => b.addEventListener("click", () => shareEvidence(b.dataset.id)));
    grid.querySelectorAll(".btn-pin").forEach(b => b.addEventListener("click", () => pinToBoard(b.dataset.id)));
  }

  function shareEvidence(id) {
    const ev = DATA.evidence.find(e => e.id === id);
    if (!ev) return;
    state.sharedByMe.add(id);
    sendPacket({ type: "SHARE_EVIDENCE", id });
    pushRadio("transfer", `Вы передали напарнику: [${ev.code}] ${ev.title}`);
    renderEvidence();
    if (state.activeModalId === id) {
      $("modalShareBtn").textContent = "Передано напарнику ✓";
    }
  }

  function openInspector(id) {
    const ev = DATA.evidence.find(e => e.id === id);
    if (!ev) return;
    state.activeModalId = id;
    $("modalImg").src = ev.image;
    $("modalImg").classList.remove("zoomed");
    $("modalCode").innerHTML = `<span>${ev.code} // ${ev.category}</span><span>${ev.date}</span>`;
    $("modalTitle").textContent = ev.title;
    $("modalDetails").innerHTML = `<p><strong>Кратко:</strong> ${escapeHtml(ev.summary)}</p>` +
      ev.details.map(d => `<p>${escapeHtml(d)}</p>`).join("");
    const isMine = ev.owner === state.role;
    $("modalShareBtn").style.display = isMine ? "inline-block" : "none";
    $("modalShareBtn").textContent = state.sharedByMe.has(id) ? "Передано напарнику ✓" : "Передать напарнику";
    $("inspectorModal").classList.add("open");
  }

  $("modalImg").addEventListener("click", () => $("modalImg").classList.toggle("zoomed"));
  $("modalCloseBtn").addEventListener("click", () => $("inspectorModal").classList.remove("open"));
  $("inspectorModal").addEventListener("click", (e) => { if (e.target === $("inspectorModal")) $("inspectorModal").classList.remove("open"); });
  $("modalShareBtn").addEventListener("click", () => { if (state.activeModalId) shareEvidence(state.activeModalId); });
  $("modalBoardBtn").addEventListener("click", () => {
    if (state.activeModalId) {
      pinToBoard(state.activeModalId);
      $("inspectorModal").classList.remove("open");
    }
  });

  $("searchInput").addEventListener("input", (e) => { state.search = e.target.value; renderEvidence(); });
  $("filterChips").querySelectorAll(".chip").forEach(ch => {
    ch.addEventListener("click", () => {
      $("filterChips").querySelectorAll(".chip").forEach(c => c.classList.remove("active"));
      ch.classList.add("active");
      state.filter = ch.dataset.filter;
      renderEvidence();
    });
  });

  // ========== EVIDENCE BOARD (DRAG + RED STRINGS) ==========
  function pinToBoard(id) {
    if (state.boardCards.some(c => c.id === id)) {
      pushRadio("sys", "Эта карточка уже закреплена на доске улик.");
      return;
    }
    const idx = state.boardCards.length;
    state.boardCards.push({ id, x: 40 + (idx % 4) * 220, y: 36 + Math.floor(idx / 4) * 185 });
    syncBoard();
    renderBoard();
    pushRadio("sys", "Улика добавлена на общую доску.");
  }

  function syncBoard() {
    sendPacket({ type: "BOARD_UPDATE", boardCards: state.boardCards, boardLinks: state.boardLinks });
  }

  function resizeBoardCanvas() {
    const stage = $("boardStage");
    const canvas = $("boardCanvas");
    canvas.width = stage.clientWidth;
    canvas.height = stage.clientHeight;
  }

  function drawBoardLinks() {
    const canvas = $("boardCanvas");
    const ctx = canvas.getContext("2d");
    ctx.clearRect(0, 0, canvas.width, canvas.height);
    ctx.strokeStyle = "#e03e3e";
    ctx.lineWidth = 2.6;
    ctx.shadowColor = "rgba(224,62,62,0.55)";
    ctx.shadowBlur = 8;

    state.boardLinks.forEach(([aId, bId]) => {
      const a = state.boardCards.find(c => c.id === aId);
      const b = state.boardCards.find(c => c.id === bId);
      if (!a || !b) return;
      ctx.beginPath();
      ctx.moveTo(a.x + 98, a.y + 4);
      const midX = (a.x + b.x) / 2 + 98;
      const midY = (a.y + b.y) / 2 + 28;
      ctx.quadraticCurveTo(midX, midY, b.x + 98, b.y + 4);
      ctx.stroke();
    });
  }

  function renderBoard() {
    const stage = $("boardStage");
    stage.querySelectorAll(".board-card").forEach(n => n.remove());
    resizeBoardCanvas();

    state.boardCards.forEach(card => {
      const ev = DATA.evidence.find(e => e.id === card.id);
      if (!ev) return;
      const el = document.createElement("div");
      el.className = "board-card" + (state.linkFirstId === card.id ? " link-selected" : "");
      el.style.left = card.x + "px";
      el.style.top = card.y + "px";
      el.innerHTML = `
        <div class="board-pin"></div>
        <button class="board-card-del" title="Убрать с доски">×</button>
        <img src="${ev.image}" alt="" />
        <div class="board-card-info">
          <div class="board-card-code">${ev.code}</div>
          <div class="board-card-title">${escapeHtml(ev.title)}</div>
        </div>
      `;

      el.querySelector(".board-card-del").addEventListener("click", (e) => {
        e.stopPropagation();
        state.boardCards = state.boardCards.filter(c => c.id !== card.id);
        state.boardLinks = state.boardLinks.filter(([a, b]) => a !== card.id && b !== card.id);
        syncBoard();
        renderBoard();
      });

      el.addEventListener("dblclick", () => openInspector(card.id));

      let dragging = false, startX = 0, startY = 0, origX = 0, origY = 0;
      el.addEventListener("pointerdown", (e) => {
        if (e.target.closest("button")) return;
        if (state.linkMode) {
          handleLinkClick(card.id);
          return;
        }
        dragging = true;
        startX = e.clientX; startY = e.clientY;
        origX = card.x; origY = card.y;
        el.setPointerCapture(e.pointerId);
      });
      el.addEventListener("pointermove", (e) => {
        if (!dragging) return;
        card.x = Math.max(8, Math.min(stage.clientWidth - 204, origX + (e.clientX - startX)));
        card.y = Math.max(12, Math.min(stage.clientHeight - 140, origY + (e.clientY - startY)));
        el.style.left = card.x + "px";
        el.style.top = card.y + "px";
        drawBoardLinks();
      });
      el.addEventListener("pointerup", () => {
        if (dragging) {
          dragging = false;
          syncBoard();
        }
      });

      stage.appendChild(el);
    });
    drawBoardLinks();
  }

  function handleLinkClick(id) {
    if (!state.linkFirstId) {
      state.linkFirstId = id;
      renderBoard();
    } else if (state.linkFirstId === id) {
      state.linkFirstId = null;
      renderBoard();
    } else {
      const exists = state.boardLinks.some(([a, b]) => (a === state.linkFirstId && b === id) || (a === id && b === state.linkFirstId));
      if (!exists) state.boardLinks.push([state.linkFirstId, id]);
      state.linkFirstId = null;
      syncBoard();
      renderBoard();
    }
  }

  $("linkModeBtn").addEventListener("click", () => {
    state.linkMode = !state.linkMode;
    state.linkFirstId = null;
    $("linkModeBtn").textContent = `Режим нити: ${state.linkMode ? "ВКЛ (выберите 2 карточки)" : "ВЫКЛ"}`;
    $("linkModeBtn").className = state.linkMode ? "primary" : "amber";
    renderBoard();
  });

  $("clearLinksBtn").addEventListener("click", () => {
    state.boardLinks = [];
    syncBoard();
    drawBoardLinks();
  });

  window.addEventListener("resize", () => { resizeBoardCanvas(); drawBoardLinks(); });

  // ========== MAP & LOGS ==========
  function renderMap() {
    const maxTime = parseFloat($("timeSlider").value);
    const hrs = Math.floor(maxTime);
    const mins = Math.round((maxTime - hrs) * 60);
    $("timeLabel").textContent = `до ${String(hrs).padStart(2, "0")}:${String(mins).padStart(2, "0")}`;

    const canvas = $("mapCanvas");
    canvas.innerHTML = "";
    DATA.mapPoints.forEach(pt => {
      const pin = document.createElement("div");
      pin.className = "map-pin" + (pt.time > maxTime ? " dim" : "");
      pin.style.left = pt.x + "%";
      pin.style.top = pt.y + "%";
      pin.innerHTML = `<div class="map-pin-dot"></div><div class="map-pin-label">${pt.code}</div>`;
      pin.addEventListener("click", () => {
        $("mapDetail").innerHTML = `<strong>${pt.code} — ${escapeHtml(pt.label)}</strong><br/>${escapeHtml(pt.desc)}`;
      });
      canvas.appendChild(pin);
    });
  }
  $("timeSlider").addEventListener("input", renderMap);

  function renderLogs() {
    const q = $("logSearch").value.trim().toLowerCase();
    const rows = DATA.logs.filter(l => !q || `${l.time} ${l.sys} ${l.obj} ${l.detail}`.toLowerCase().includes(q));
    $("logsBody").innerHTML = rows.map(l => `
      <tr>
        <td style="font-family:var(--font-mono); white-space:nowrap;">${l.time}</td>
        <td style="font-family:var(--font-mono);" class="flag-${l.flag}">${l.sys}</td>
        <td><strong>${escapeHtml(l.obj)}</strong><br/><span style="color:var(--muted);">${escapeHtml(l.detail)}</span></td>
      </tr>
    `).join("");
  }
  $("logSearch").addEventListener("input", renderLogs);

  // ========== AUDIO ARCHIVE ==========
  function renderAudio() {
    const grid = $("audioGrid");
    grid.innerHTML = DATA.audio.map(a => `
      <div class="audio-card" data-aid="${a.id}">
        <div class="audio-meta">${a.meta} (${a.duration})</div>
        <div style="font-weight:600; font-size:15px;">${escapeHtml(a.title)}</div>
        <canvas class="audio-vis" id="vis-${a.id}" width="360" height="64"></canvas>
        <audio id="audel-${a.id}" controls preload="metadata" src="${a.file}"></audio>
        <button class="ghost btn-trans" data-aid="${a.id}">Показать / скрыть расшифровку</button>
        <div class="transcript-box" id="tr-${a.id}">
          ${a.transcript.map(line => `<div>${escapeHtml(line)}</div>`).join("")}
        </div>
      </div>
    `).join("");

    grid.querySelectorAll(".btn-trans").forEach(btn => {
      btn.addEventListener("click", () => {
        $(`tr-${btn.dataset.aid}`).classList.toggle("open");
      });
    });

    DATA.audio.forEach(a => attachVisualizer($(`audel-${a.id}`), $(`vis-${a.id}`)));
  }

  function attachVisualizer(audioEl, canvas) {
    const ctx = canvas.getContext("2d");
    let audioCtx = null, analyser = null, dataArr = null;

    function drawIdle() {
      ctx.fillStyle = "#07090d";
      ctx.fillRect(0, 0, canvas.width, canvas.height);
      ctx.strokeStyle = "rgba(217,56,58,0.4)";
      ctx.beginPath();
      ctx.moveTo(0, canvas.height / 2);
      ctx.lineTo(canvas.width, canvas.height / 2);
      ctx.stroke();
    }
    drawIdle();

    audioEl.addEventListener("play", () => {
      try {
        if (!audioCtx) {
          audioCtx = new (window.AudioContext || window.webkitAudioContext)();
          const src = audioCtx.createMediaElementSource(audioEl);
          analyser = audioCtx.createAnalyser();
          analyser.fftSize = 128;
          src.connect(analyser);
          analyser.connect(audioCtx.destination);
          dataArr = new Uint8Array(analyser.frequencyBinCount);
        }
        if (audioCtx.state === "suspended") audioCtx.resume();
        const loop = () => {
          if (audioEl.paused || audioEl.ended) { drawIdle(); return; }
          requestAnimationFrame(loop);
          analyser.getByteFrequencyData(dataArr);
          ctx.fillStyle = "#07090d";
          ctx.fillRect(0, 0, canvas.width, canvas.height);
          const barW = canvas.width / dataArr.length;
          for (let i = 0; i < dataArr.length; i++) {
            const h = (dataArr[i] / 255) * canvas.height;
            ctx.fillStyle = i % 2 === 0 ? "#d9383a" : "#e2a23b";
            ctx.fillRect(i * barW, canvas.height - h, barW - 2, h);
          }
        };
        loop();
      } catch (_) {}
    });
  }

  // ========== PROSECUTOR REPORT ==========
  function populateReport() {
    const fill = (id, opts) => {
      $(id).innerHTML = `<option value="">— Выберите вариант —</option>` +
        opts.map(o => `<option value="${o.value}">${escapeHtml(o.label)}</option>`).join("");
    };
    fill("selSuspect", DATA.reportOptions.suspect);
    fill("selSite", DATA.reportOptions.site);
    fill("selCover", DATA.reportOptions.cover);
    fill("selConflict", DATA.reportOptions.conflict);
  }

  async function sha256Hex(str) {
    const buf = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(str));
    return [...new Uint8Array(buf)].map(b => b.toString(16).padStart(2, "0")).join("");
  }

  async function decryptDebrief(parts) {
    const keyBuf = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(parts.join("|")));
    const key = new Uint8Array(keyBuf);
    const bin = atob(DATA.meta.encryptedDebrief);
    const out = new Uint8Array(bin.length);
    for (let i = 0; i < bin.length; i++) out[i] = bin.charCodeAt(i) ^ key[i % key.length];
    return new TextDecoder().decode(out);
  }

  $("submitReportBtn").addEventListener("click", async () => {
    const parts = [$("selSuspect").value, $("selSite").value, $("selCover").value, $("selConflict").value];
    if (parts.some(p => !p)) {
      const box = $("reportStatus");
      box.className = "report-status err";
      box.textContent = "Заполните все 4 звена обвинения перед отправкой в Прокуратуру.";
      return;
    }
    state.attempts++;
    $("attemptCounter").textContent = `Попыток: ${state.attempts}`;

    const hashes = await Promise.all(parts.map(p => sha256Hex(DATA.meta.salt + p)));
    const matches = hashes.filter((h, i) => h === DATA.meta.sealedHashes[i]).length;
    const box = $("reportStatus");

    if (matches === 4) {
      const debrief = await decryptDebrief(parts);
      box.className = "report-status ok";
      box.textContent = debrief;
      pushRadio("sys", "ПРОКУРАТУРА ПРИНЯЛА РАПОРТ (4 из 4). ДЕЛО № 409-П РАСКРЫТО!");
    } else {
      box.className = "report-status err";
      box.textContent = `ВОЗВРАТ НА ДОРАБОТКУ.\nПрокуратура подтвердила звеньев: ${matches} из 4.\nСверьте противоречия с напарником и проверьте таймлайн.`;
    }
  });

  function escapeHtml(s) {
    return String(s).replace(/[&<>"']/g, m => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[m]));
  }

  function initSession() {
    renderEvidence();
    renderBoard();
    renderMap();
    renderLogs();
    renderAudio();
    populateReport();
    initNetwork();
  }
})();
