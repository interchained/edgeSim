(() => {
  "use strict";
  const byId = id => document.getElementById(id);
  let state, historical, refreshId = 0, preparingRun, replacing = false;
  const clock = new Intl.DateTimeFormat("en-GB", {timeZone:"UTC",hour:"2-digit",minute:"2-digit",second:"2-digit"});
  function notify(message) {
    Guide.toast("Console", message);
  }
  async function api(op, body, signal) {
    const response = await fetch("/api/" + op, body === undefined ? {signal} : {signal,
      method:"POST", headers:{"Content-Type":"application/json"}, body:JSON.stringify(body)
    });
    if (!response.ok) {
      const issue = await response.json().catch(() => ({}));
      throw Error(issue.error || response.statusText);
    }
    const result = await response.json();
    if (body !== undefined) Guide.action(op, body, result);
    return result;
  }
  async function openView(mode, target) {
    if (!state || replacing) return;
    const run = state.run_id;
    return Investigate.open(mode, {state, api, stopServer, cue:Guide.cue, record:typeof target === "string" ? {id:target} : target,
      initialSeq:mode === "history" ? target : undefined, initialTime:mode === "temporal" ? target : undefined,
      onRewind(data) {if (state?.run_id !== run) return; historical = data; render(); byId("operations").scrollIntoView();},
      onLive() {historical = null; render();}
    });
  }
  let stopping = false, shutdownVisible = false;
  async function stopServer() {
    if (stopping) return;
    stopping = true;
    try {await api("shutdown", {});} catch (error) {stopping = false; poll(); throw error;}
    showShutdown();
  }
  function showShutdown() {
    if (shutdownVisible) return;
    shutdownVisible = stopping = true;
    timeTravel.stop();
    byId("boot-phase").textContent = "SYSTEM SHUTDOWN";
    byId("boot-time").setAttribute("aria-label", "Shutdown elapsed time");
    document.body.classList.remove("fresh-busy");
    document.body.classList.add("stopping");
    let receipt = "", note = "";
    document.querySelectorAll("dialog[open]").forEach(dialog => dialog.close());
    document.body.classList.add("booting");
    byId("boot-panel").hidden = false;
    byId("boot-stop").hidden = true;
    byId("boot-progress").hidden = true;
    byId("boot-title").textContent = "Shutdown accepted. Closing local stores.";
    byId("mode").textContent = "Stopping";
    byId("boot-time").textContent = "";
    const started = performance.now();
    const monitor = async () => {
      try {
        const status = await fetch("/api/startup", {cache:"no-store", signal:AbortSignal.timeout(1500)}).then(r => r.json());
        receipt = status.checkpoint || receipt;
        note = status.note || note;
        byId("boot-title").textContent = [status.stage, receipt !== status.stage && receipt, note].filter(Boolean).join(" · ");
      } catch (error) {
        if (error.name !== "TimeoutError") {
          byId("boot-title").textContent = ["The console is offline.", receipt, note].filter(Boolean).join(" ");
          byId("mode").textContent = "Disconnected";
          return;
        }
      }
      byId("boot-time").textContent = Math.floor((performance.now() - started) / 1000) + " s";
      setTimeout(monitor, 500);
    };
    monitor();
  }
  const ctx = {api, refresh, openView, notify, stopServer};
  function setReplacing(active) {
    replacing = active;
    state = null;
    historical = null;
    preparingRun = null;
    ++refreshId;
    document.body.classList.toggle("fresh-busy", active);
    document.body.classList.add("booting");
    document.body.classList.remove("historical");
    byId("boot-panel").hidden = active;
    byId("boot-title").textContent = "Connecting to live stores";
    byId("last-check").hidden = true;
    byId("mode").textContent = active ? "Replacing stores" : "Connecting";
    byId("clock").textContent = "— UTC";
    byId("time-cache").textContent = "";
    document.querySelectorAll("dialog[open]").forEach(dialog => dialog.close());
  }
  function render() {
    if (!state || replacing) return;
    timeTravel.liveChanged();
    const error = state.writer_error || state.error;
    const display = historical || state;
    document.body.classList.toggle("historical", Boolean(historical));
    byId("mode").textContent = error ? "Worker error" : historical ? "AS OF #" + historical.seq : state.running ? "Live simulation" : "Simulation paused";
    byId("mode").title = error || "";
    if (preparingRun !== state.run_id) {
      const run = state.run_id;
      preparingRun = run;
      api("prepare-history", {}).catch(() => {
        if (preparingRun === run) preparingRun = null;
      });
    }
    const cached = state.history_cached || 0;
    byId("time-cache").textContent = state.history_prepare_error ? "History preparation interrupted. Retrying the last incomplete page." :
      cached < state.head ? "Journal history in memory through #" + cached.toLocaleString() + " · sealed head #" + state.head.toLocaleString()
        : "Journal history in memory through #" + cached.toLocaleString();
    byId("clock").textContent = state.clock ? clock.format(new Date(state.clock)) + " UTC" : "— UTC";
    byId("availability").textContent = state.fleet.filter(x => ["online","fault"].includes(x.status)).length + " / " + state.fleet.length;
    byId("alert-count").textContent = state.alerts.filter(x => x.state === "open").length;
    byId("seq").textContent = "#" + state.head.toLocaleString();
    byId("backlog").textContent = state.backlog.toLocaleString();
    byId("pause").textContent = state.running ? "Pause simulation" : "Resume simulation";
    byId("fleet-title").textContent = historical ? "Fleet & incidents at #" + historical.seq : "Fleet & incidents";
    byId("live").hidden = !historical;
    const last = state.verification, summary = byId("last-check");
    summary.hidden = !last;
    if (last) {
      summary.dataset.tone = last.stale ? "stale" : last.verdict;
      summary.textContent = last.stale ? "Direct SQL committed · Verify records to compare the change." :
        last.verdict === "chain_failed" ? "Journal integrity failed · reconciliation unavailable." :
        last.verdict === "mismatch" ? "Last comparison failed · " + last.count + " divergent records at #" + last.head :
        "Records matched at #" + last.head;
    }
    Guide.observe(state);
    Topology.update(state);
    Evaluator.custody(state.network.Remote);
    Walkthrough.update(state);
    FleetView.update(display, {...ctx,state,historical:Boolean(historical)});
    Deck.update(state);
  }
  async function refresh() {
    if (replacing) return;
    const id = ++refreshId;
    const data = await api("state");
    if (!stopping && !replacing && id === refreshId && timeTravel.accepts(data.run_id)) {
      if (state?.run_id !== data.run_id) historical = null;
      state = data;
      render();
    }
  }
  async function poll() {
    if (stopping) return;
    if (replacing) {setTimeout(poll, 450); return;}
    try {
      if (!state) {
        const boot = await api("startup");
        if (stopping) return;
        if (replacing) {setTimeout(poll, 450); return;}
        if (boot.stopping) {stopping = true; showShutdown(); return;}
        byId("boot-title").textContent = boot.error || boot.stage;
        byId("boot-time").textContent = boot.elapsed + " s";
        byId("mode").textContent = boot.error ? "Startup stopped" : "Starting";
        byId("boot-panel").classList.toggle("failed", Boolean(boot.error));
        if (!boot.ready) {setTimeout(poll, 600); return;}
      }
      await refresh();
      if (stopping) return;
      if (state && !replacing) {
        byId("boot-panel").hidden = true;
        document.body.classList.remove("booting");
      }
    } catch (e) {
      if (stopping) return;
      if (!replacing) {byId("mode").textContent = "Connection interrupted"; notify(e.message);}
    }
    setTimeout(poll, 1200);
  }
  byId("boot-stop").onclick = async () => {
    try {await stopServer();}
    catch (e) {notify(e.message);}
  };
  byId("stop-main").onclick = byId("boot-stop").onclick;
  byId("verify").onclick = () => openView("verify");
  byId("live").onclick = () => {historical = null; render();};
  byId("pause").onclick = async () => {
    if (!state) return;
    try {await api(state.running ? "pause" : "resume", {}); await refresh();}
    catch(e) {notify(e.message);}
  };
  document.querySelector(".dialog-close").onclick = () => byId("investigation").close();
  const timeTravel = TimeTravel.init(api, openView, () => state?.run_id, setReplacing, showShutdown);
  Guide.init();
  Incident.init(api, Guide.cue);
  Evaluator.init(api);
  Deck.init(ctx);
  Walkthrough.init(ctx);
  timeTravel.ready.finally(poll);
})();
