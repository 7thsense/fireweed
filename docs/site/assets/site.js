(function () {
  function copyText(text, button) {
    function done() {
      var original = button.textContent;
      button.textContent = "copied";
      window.setTimeout(function () {
        button.textContent = original;
      }, 1200);
    }

    if (navigator.clipboard && navigator.clipboard.writeText) {
      navigator.clipboard.writeText(text).then(done).catch(function () {
        fallbackCopy(text, done);
      });
    } else {
      fallbackCopy(text, done);
    }
  }

  function fallbackCopy(text, done) {
    var area = document.createElement("textarea");
    area.value = text;
    area.setAttribute("readonly", "");
    area.style.position = "absolute";
    area.style.left = "-9999px";
    document.body.appendChild(area);
    area.select();
    try {
      document.execCommand("copy");
      done();
    } catch (_err) {
      // Ignore: copy is progressive enhancement.
    }
    document.body.removeChild(area);
  }

  document.querySelectorAll(".code-block, .command-block").forEach(function (block) {
    var pre = block.querySelector("pre");
    var label = block.querySelector(".label");
    if (!pre || !label || label.querySelector(".copy-btn")) {
      return;
    }
    var button = document.createElement("button");
    button.type = "button";
    button.className = "copy-btn";
    button.textContent = "copy";
    button.addEventListener("click", function () {
      copyText(pre.textContent || "", button);
    });
    label.appendChild(button);
  });

  // ── Interactive tabs (statement cards & expression reference) ──────
  document.querySelectorAll("[data-tabgroup]").forEach(function (group) {
    var tabs = Array.prototype.slice.call(group.querySelectorAll('[role="tab"]'));
    var panels = Array.prototype.slice.call(group.querySelectorAll('[role="tabpanel"]'));
    if (!tabs.length || !panels.length) {
      return;
    }

    function activate(tab) {
      var targetId = tab.getAttribute("aria-controls");
      tabs.forEach(function (t) {
        var active = t === tab;
        t.setAttribute("aria-selected", active ? "true" : "false");
        t.tabIndex = active ? 0 : -1;
      });
      panels.forEach(function (p) {
        p.hidden = p.id !== targetId;
      });
    }

    tabs.forEach(function (tab, idx) {
      tab.addEventListener("click", function () {
        activate(tab);
      });
      tab.addEventListener("keydown", function (ev) {
        if (ev.key === "ArrowRight" || ev.key === "ArrowLeft") {
          ev.preventDefault();
          var next = (idx + (ev.key === "ArrowRight" ? 1 : -1) + tabs.length) % tabs.length;
          tabs[next].focus();
          activate(tabs[next]);
        }
      });
    });

    activate(tabs[0]);
  });

  // ── Statement search & category filter ─────────────────────────────
  var filterRoot = document.querySelector("[data-stmt-explorer]");
  if (filterRoot) {
    var searchInput = filterRoot.querySelector("[data-stmt-search]");
    var filterButtons = Array.prototype.slice.call(
      filterRoot.querySelectorAll("[data-stmt-filter]")
    );
    var cards = Array.prototype.slice.call(filterRoot.querySelectorAll(".stmt-card"));
    var countEl = filterRoot.querySelector("[data-stmt-count]");
    var emptyEl = filterRoot.querySelector("[data-stmt-empty]");
    var activeCat = "all";

    function applyFilter() {
      var q = (searchInput ? searchInput.value : "").trim().toLowerCase();
      var shown = 0;
      cards.forEach(function (card) {
        var cats = (card.getAttribute("data-cats") || "").split(",");
        var hay = (card.getAttribute("data-search") || "").toLowerCase();
        var catOk = activeCat === "all" || cats.indexOf(activeCat) !== -1;
        var qOk = !q || hay.indexOf(q) !== -1;
        var vis = catOk && qOk;
        card.classList.toggle("is-hidden", !vis);
        if (vis) {
          shown += 1;
        }
      });
      if (countEl) {
        countEl.textContent = shown + " of " + cards.length + " statements";
      }
      if (emptyEl) {
        emptyEl.hidden = shown > 0;
      }
    }

    filterButtons.forEach(function (btn) {
      btn.addEventListener("click", function () {
        activeCat = btn.getAttribute("data-stmt-filter") || "all";
        filterButtons.forEach(function (b) {
          b.setAttribute("aria-pressed", b === btn ? "true" : "false");
        });
        applyFilter();
      });
    });

    if (searchInput) {
      searchInput.addEventListener("input", applyFilter);
    }

    function focusStatement(id) {
      var target = document.getElementById(id);
      if (!target || !target.classList.contains("stmt-card")) {
        return;
      }
      if (target.classList.contains("is-hidden")) {
        activeCat = "all";
        if (searchInput) {
          searchInput.value = "";
        }
        filterButtons.forEach(function (b) {
          b.setAttribute(
            "aria-pressed",
            b.getAttribute("data-stmt-filter") === "all" ? "true" : "false"
          );
        });
        applyFilter();
      }
      cards.forEach(function (c) {
        c.classList.remove("is-highlight");
      });
      target.classList.add("is-highlight");
      target.scrollIntoView({ behavior: "smooth", block: "start" });
      window.setTimeout(function () {
        target.classList.remove("is-highlight");
      }, 1800);
    }

    document.querySelectorAll('a[href^="#stmt-"]').forEach(function (link) {
      link.addEventListener("click", function (ev) {
        var href = link.getAttribute("href");
        if (href && href.length > 1) {
          ev.preventDefault();
          var id = href.slice(1);
          if (window.history && window.history.replaceState) {
            window.history.replaceState(null, "", href);
          }
          focusStatement(id);
        }
      });
    });

    if (window.location.hash && window.location.hash.indexOf("#stmt-") === 0) {
      focusStatement(window.location.hash.slice(1));
    }
  }

  // ── NVMe vs. S3 durability advisor ─────────────────────────────────
  var advisor = document.querySelector("[data-advisor]");
  if (advisor) {
    var pills = Array.prototype.slice.call(advisor.querySelectorAll("[data-advisor-btn]"));
    var durEl = advisor.querySelector("[data-advisor-dur]");
    var ridEl = advisor.querySelector("[data-advisor-rid]");
    var batchEl = advisor.querySelector("[data-advisor-batch]");
    var whyEl = advisor.querySelector("[data-advisor-why]");

    function pick(btn) {
      pills.forEach(function (b) {
        b.setAttribute("aria-pressed", b === btn ? "true" : "false");
      });
      if (durEl) durEl.textContent = btn.getAttribute("data-dur") || "";
      if (ridEl) ridEl.textContent = btn.getAttribute("data-rid") || "";
      if (batchEl) batchEl.textContent = btn.getAttribute("data-batch") || "";
      if (whyEl) whyEl.textContent = btn.getAttribute("data-why") || "";
    }

    pills.forEach(function (btn) {
      btn.addEventListener("click", function () {
        pick(btn);
      });
    });
    if (pills.length) {
      pick(pills[0]);
    }
  }
})();
