(function () {
  var root = document.getElementById("operation-root");
  if (!root || root.dataset.running !== "true" || typeof EventSource === "undefined") {
    return;
  }
  var opID = root.dataset.opId;
  var log = document.getElementById("op-live-log");
  var stagesBody = document.getElementById("op-stages");
  var es = new EventSource("/console/operations/" + encodeURIComponent(opID) + "/events");

  var maxLines = 1000;
  function appendLine(text) {
    if (!log || !text) return;
    while (log.childElementCount >= maxLines) {
      log.removeChild(log.firstChild);
    }
    var p = document.createElement("div");
    p.textContent = text;
    log.appendChild(p);
  }

  es.addEventListener("stage", function (ev) {
    try {
      var st = JSON.parse(ev.data);
      if (stagesBody && st && st.name) {
        var key = st.name + "::" + (st.target || "");
        var existing = stagesBody.querySelector('tr[data-stage="' + CSS.escape(key) + '"]');
        if (!existing) {
          existing = document.createElement("tr");
          existing.setAttribute("data-stage", key);
          for (var i = 0; i < 3; i++) {
            existing.appendChild(document.createElement("td"));
          }
          stagesBody.appendChild(existing);
        }
        existing.children[0].textContent = st.name;
        existing.children[1].textContent = st.target || "";
        existing.children[2].textContent = st.status || "";
      }
    } catch (_) {}
  });

  es.addEventListener("progress", function (ev) {
    try {
      var p = JSON.parse(ev.data);
      var msg = [p.phase, p.item, p.state].filter(Boolean).join(": ");
      appendLine(msg);
    } catch (_) {}
  });

  es.addEventListener("build_log", function (ev) {
    try {
      var b = JSON.parse(ev.data);
      if (b && b.line) {
        appendLine(b.line);
      }
    } catch (_) {}
  });

  function finish() {
    es.close();
    window.location.reload();
  }

  es.addEventListener("done", finish);
  es.addEventListener("error", function (ev) {
    if (ev && ev.data) {
      finish();
      return;
    }
    if (es.readyState === EventSource.CLOSED) {
      window.setTimeout(function () {
        window.location.reload();
      }, 2000);
    }
  });
  es.addEventListener("interrupted", finish);
})();
