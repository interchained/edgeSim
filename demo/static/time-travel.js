window.TimeTravel = (() => {
  const get = id => document.getElementById("time-" + id);
  const fresh = id => document.getElementById("fresh-" + id);
  const stamp = value => value.replace("T", " ").replace(/(?:Z|\+00:00)$/, " UTC");

  function init(api, openView, liveId, setReplacing, showShutdown) {
    let evidence;
    async function loadEvidence() {
      try {
        const result = await api("review");
        const check = result.report?.criteria?.A9;
        if (check?.verdict !== "PASS") throw Error("Open Evaluator review to run or inspect the A9 partition reconstruction.");
        evidence = check.evidence;
        get("origin").textContent = result.origin === "session" ? "Session rehearsal · separate stores · A9" : "Recorded rehearsal · A9";
        get("cutoff").textContent = stamp(evidence.cutoff);
        get("old").textContent = evidence.believed.pressure;
        get("arrival").textContent = evidence.believed.alert_times.length + " R-5 alerts in the journal through #" + evidence.believed_seq + ". Last reading at " + stamp(evidence.believed.reading_time) + ".";
        get("reconstruct").disabled = false;
      } catch (error) { get("status").textContent = error.message; }
    }
    get("reconstruct").onclick = () => {
      const recovered = evidence.valid_as_of;
      get("new").textContent = recovered.pressure;
      get("valid").textContent = recovered.alert_times.length + (recovered.alert_times.length === 1 ? " R-5 alert" : " R-5 alerts") + " at this cutoff. Source reading at " + stamp(recovered.reading_time) + ".";
      get("cover").hidden = true;
      get("answer").hidden = false;
      get("return").focus({preventScroll:true});
      get("status").textContent = "The cutoff stayed fixed. After reconnect, the journal placed the delayed measurement at its source time. The earlier operator view is still available.";
    };
    get("return").onclick = () => {
      get("answer").hidden = true;
      get("cover").hidden = false;
      get("status").textContent = "";
      get("reconstruct").focus({preventScroll:true});
    };
    get("investigate").onclick = () => openView("temporal");
    get("history").onclick = () => openView("history");

    let current, confirmation, posting = false, timer, revision = 0, stepSignature, busy = false, stopped = false;
    let submitIssue, disconnectedAt;
    function controls() {
      get("run").disabled = disconnectedAt != null || !current?.available || !liveId() || posting || busy || !!confirmation;
      fresh("replace").disabled = disconnectedAt != null || posting || !confirmation || confirmation !== liveId();
    }
    function closeConfirm() {
      confirmation = null;
      fresh("confirm").hidden = true;
      get("run").setAttribute("aria-expanded", "false");
      controls();
    }
    function lock(value) {
      if (value === busy) return;
      busy = value;
      setReplacing(value);
    }
    function message(text) {
      fresh("error").textContent = text || "";
      fresh("error").hidden = !text;
    }
    function reflect(job) {
      if (stopped) return;
      if (job.stopping) { showShutdown(); return; }
      current = job;
      fresh("panel").dataset.state = job.state;
      if (job.state === "running") closeConfirm();
      if (job.state === "complete" && job.run_id && job.run_id === liveId() && !busy) lock(true);
      lock(job.state === "running");
      if (submitIssue?.id === job.run_id && ["running","complete"].includes(job.state)) submitIssue = null;
      message(job.error || submitIssue?.message);
      const statuses = {
        idle: "Replace the current fleet and its sealed history with newly initialized local stores.",
        running: "Replacing the live PostgreSQL cluster and NEDB journal.",
        complete: "Store replacement completed.",
        failed: "Store replacement stopped."
      };
      fresh("status").textContent = job.available || job.state !== "idle" ? statuses[job.state] : job.reason || "Fresh stores are unavailable for this database.";
      const steps = job.steps || [], signature = JSON.stringify(steps);
      if (signature !== stepSignature) {
        stepSignature = signature;
        fresh("steps").replaceChildren(...steps.map(step => {
          const li = document.createElement("li"), label = document.createElement("strong"), badge = document.createElement("span");
          li.dataset.state = step.state;
          label.textContent = step.label;
          badge.textContent = step.state;
          li.append(label,badge);
          if (step.detail) {
            const detail = document.createElement("small");
            detail.textContent = step.detail;
            li.append(detail);
          }
          return li;
        }));
        fresh("steps").hidden = steps.length === 0;
      }
      controls();
    }
    function schedule(delay) {
      if (stopped) return;
      clearTimeout(timer);
      timer = setTimeout(check, delay);
    }
    async function check() {
      const version = ++revision;
      try {
        const job = await api("fresh-stores", undefined, AbortSignal.timeout(3000));
        if (revision === version) {
          disconnectedAt = null;
          reflect(job);
        }
      } catch (error) {
        if (revision === version) {
          disconnectedAt ??= Date.now();
          const seconds = Math.floor((Date.now() - disconnectedAt) / 1000);
          get("run").disabled = true;
          fresh("replace").disabled = true;
          fresh("status").textContent = "Reconnecting to the EdgeSim launcher · " + seconds + " s";
          const last = current?.steps?.at(-1);
          message((last ? "Last reported step: " + last.label + ". " : "") +
            (seconds >= 10 ? "If the terminal has returned to its prompt, run python -m demo to resume. " : "") +
            "This page will reconnect automatically.");
        }
      } finally {
        if (revision === version) schedule(busy ? 450 : 1500);
      }
    }
    get("run").onclick = () => {
      if (!current?.available || busy || !liveId()) return;
      submitIssue = null;
      message();
      confirmation = liveId();
      fresh("confirm").hidden = false;
      get("run").setAttribute("aria-expanded","true");
      controls();
      fresh("cancel").focus({preventScroll:true});
    };
    fresh("cancel").onclick = () => { closeConfirm(); get("run").focus({preventScroll:true}); };
    fresh("replace").onclick = async () => {
      if (posting || !confirmation || !current?.available || confirmation !== liveId()) return;
      const id = confirmation;
      posting = true;
      clearTimeout(timer);
      ++revision;
      closeConfirm();
      lock(true);
      fresh("status").textContent = "Submitting the replacement request…";
      try {
        reflect(await api("fresh-stores", {confirm:"REPLACE",run_id:id}));
      } catch (error) {
        submitIssue = {id, message:error.message};
        message(error.message);
        fresh("status").textContent = "Checking whether the replacement request was accepted…";
      } finally {
        posting = false;
        controls();
        schedule(0);
      }
    };
    loadEvidence();
    return {ready:check(), stop() {
      stopped = true;
      ++revision;
      clearTimeout(timer);
    }, accepts(run) {
      return !busy && !(current?.state === "complete" && current.run_id === run);
    }, liveChanged() {
      if (confirmation && confirmation !== liveId()) closeConfirm();
      controls();
    }};
  }
  return {init};
})();
