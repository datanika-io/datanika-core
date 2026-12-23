"""Apply document ``lang`` and ``dir`` from the stored locale (core#1774).

The locale preference already lives on ``I18nState.locale`` (cookie
``datanika_locale``). This module reads that value. It does not write a cookie
and it does not add a second store.

The head script runs on every full load, so a reload keeps the code and the
direction. ``I18nState.set_locale`` calls ``window.datanikaApplyDocumentLocale``
so another choice changes both without a reload.
"""

from __future__ import annotations

import reflex as rx

# §6.3: these stay left to right, each as its own run, inside an Arabic page.
# ``code`` / ``pre`` cover inline and block code, SQL previews, shown API keys,
# cron expressions rendered as ``rx.code``, and identifier chips. ``#sql-editor``
# is the SQL statement in the editor. ``[data-ltr]`` marks connection-form
# hostnames, URLs, file paths, JSON, and API-key fields. Heuristic marks use
# ``data-ltr-auto`` so a later text change can clear them.
DOCUMENT_LOCALE_CSS = """
code, pre, kbd, samp, #sql-editor, [data-ltr="true"], [data-ltr-auto="true"] {
  direction: ltr;
  unicode-bidi: isolate;
}
html[dir="rtl"] code,
html[dir="rtl"] pre,
html[dir="rtl"] kbd,
html[dir="rtl"] samp,
html[dir="rtl"] #sql-editor,
html[dir="rtl"] [data-ltr="true"],
html[dir="rtl"] [data-ltr-auto="true"] {
  text-align: left;
}
""".strip()

DOCUMENT_LOCALE_JS = r"""
(function () {
  var SUPPORTED = {"en": 1, "ru": 1, "el": 1, "de": 1, "fr": 1, "es": 1, "zh": 1, "ar": 1, "sr": 1};

  function readStoredLocale() {
    var parts = document.cookie ? document.cookie.split(";") : [];
    for (var i = 0; i < parts.length; i++) {
      var part = parts[i].trim();
      if (part.indexOf("datanika_locale=") !== 0) continue;
      var raw = decodeURIComponent(part.substring("datanika_locale=".length));
      if (raw.charAt(0) === '"') {
        try { raw = JSON.parse(raw); } catch (err) {}
      }
      return SUPPORTED[raw] ? raw : "en";
    }
    return "en";
  }

  function markLtr(node) {
    if (!node || node.nodeType !== 1) return;
    node.setAttribute("dir", "ltr");
    node.setAttribute("data-ltr", "true");
    node.style.unicodeBidi = "isolate";
  }

  function markAuto(node) {
    markLtr(node);
    node.setAttribute("data-ltr-auto", "true");
  }

  function unmarkAuto(node) {
    if (!node || node.nodeType !== 1) return;
    if (node.getAttribute("data-ltr-auto") !== "true") return;
    node.removeAttribute("data-ltr-auto");
    node.removeAttribute("data-ltr");
    if (node.getAttribute("dir") === "ltr") node.removeAttribute("dir");
    node.style.unicodeBidi = "";
  }

  function looksLikeCron(text) {
    var parts = text.split(/\s+/);
    if (parts.length < 5 || parts.length > 6) return false;
    return parts.every(function (part) {
      return /^[\d*,\/\-]+$/.test(part);
    });
  }

  function looksLikeHostname(text) {
    var host = /^[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?/;
    var rest = /(?:\.[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?)+$/;
    return host.test(text) && rest.test(text) && text.indexOf(".") !== -1;
  }

  function looksLikeConnectionOrUrl(text) {
    return /^[A-Za-z][A-Za-z0-9+.-]*:\/\//.test(text);
  }

  function looksLikePath(text) {
    return /^(?:[A-Za-z]:[\\/]|\/|\.\/|\.\.\/)/.test(text) && text.indexOf(" ") === -1;
  }

  function looksLikeJson(text) {
    return (text.charAt(0) === "{" && text.charAt(text.length - 1) === "}") ||
      (text.charAt(0) === "[" && text.charAt(text.length - 1) === "]");
  }

  function looksLikeApiKey(text) {
    return /^(?:dk_|sk_|key_)[A-Za-z0-9_\-]{8,}$/.test(text) ||
      (/^[A-Za-z0-9_\-]{24,}$/.test(text) && /[A-Za-z]/.test(text) && /\d/.test(text));
  }

  function looksLikeNumericValue(text) {
    if (/^\d{4}-\d{2}-\d{2}(?:[T ][\d:.+-Z]+)?$/.test(text)) return true;
    return /^\d+(?:[.,]\d+)?(?:\s?(?:%|ms|s|m|h|B|KB|MB|GB|TB|KiB|MiB|GiB|TiB))?$/.test(text);
  }

  function looksLikeIdentifier(text) {
    // A bare English word is a label or a status, not a schema identifier.
    if (/^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)+$/.test(text)) return true;
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(text)) return false;
    return text.indexOf("_") !== -1 || /\d/.test(text);
  }

  function looksLikeSection63(text) {
    return (
      looksLikeCron(text) ||
      looksLikeHostname(text) ||
      looksLikeConnectionOrUrl(text) ||
      looksLikePath(text) ||
      looksLikeJson(text) ||
      looksLikeApiKey(text) ||
      looksLikeNumericValue(text) ||
      looksLikeIdentifier(text)
    );
  }

  var EMBEDDED_RUN = new RegExp(
    "(?:[A-Za-z][A-Za-z0-9+.-]*:\\/\\/[^\\s]+)" +
      "|(?:[A-Za-z]:[\\\\/][^\\s]+)" +
      "|(?:\\/(?:[^\\s/]+\\/)*[^\\s/]+)" +
      "|(?:\\d{4}-\\d{2}-\\d{2}(?:[T ][\\d:.+-Z]+)?)" +
      "|(?:\\d+(?:[.,]\\d+)?(?:\\s?(?:%|ms|s|m|h|B|KB|MB|GB|TB|KiB|MiB|GiB|TiB))?)" +
      "|(?:[A-Za-z_][A-Za-z0-9_]*_[A-Za-z0-9_]*)" +
      "|(?:[A-Za-z0-9-]+(?:\\.[A-Za-z0-9-]+)+)",
    "g"
  );

  function ancestorIsPermanentLtr(node) {
    var el = node.parentElement;
    while (el) {
      var tag = el.tagName;
      if (tag === "CODE" || tag === "PRE" || tag === "KBD" || tag === "SAMP") return true;
      if (tag === "SCRIPT" || tag === "STYLE" || tag === "TEXTAREA" || tag === "INPUT") {
        return true;
      }
      if (el.id === "sql-editor") return true;
      if (
        el.getAttribute("data-ltr") === "true" &&
        el.getAttribute("data-ltr-auto") !== "true" &&
        el.getAttribute("data-ltr-wrap") !== "true"
      ) {
        return true;
      }
      el = el.parentElement;
    }
    return false;
  }

  function unwrapEmbedded(root) {
    var wraps = root.querySelectorAll("[data-ltr-wrap='true']");
    for (var i = 0; i < wraps.length; i++) {
      var span = wraps[i];
      var parent = span.parentNode;
      if (!parent) continue;
      while (span.firstChild) parent.insertBefore(span.firstChild, span);
      parent.removeChild(span);
      parent.normalize();
    }
  }

  function wrapTextNode(node) {
    var text = node.nodeValue || "";
    if (!text || ancestorIsPermanentLtr(node)) return;
    EMBEDDED_RUN.lastIndex = 0;
    if (!EMBEDDED_RUN.test(text)) return;
    EMBEDDED_RUN.lastIndex = 0;
    var frag = document.createDocumentFragment();
    var last = 0;
    var match;
    while ((match = EMBEDDED_RUN.exec(text))) {
      if (match.index > last) {
        frag.appendChild(document.createTextNode(text.slice(last, match.index)));
      }
      var span = document.createElement("span");
      span.setAttribute("dir", "ltr");
      span.setAttribute("data-ltr", "true");
      span.setAttribute("data-ltr-wrap", "true");
      span.style.unicodeBidi = "isolate";
      span.appendChild(document.createTextNode(match[0]));
      frag.appendChild(span);
      last = match.index + match[0].length;
    }
    if (last < text.length) frag.appendChild(document.createTextNode(text.slice(last)));
    if (node.parentNode) node.parentNode.replaceChild(frag, node);
  }

  function wrapEmbeddedRuns(root) {
    if (!root || !document.createTreeWalker) return;
    var walker = document.createTreeWalker(root, NodeFilter.SHOW_TEXT, null);
    var nodes = [];
    while (walker.nextNode()) nodes.push(walker.currentNode);
    for (var i = 0; i < nodes.length; i++) wrapTextNode(nodes[i]);
  }

  function isolateSection63Runs(root) {
    unwrapEmbedded(root);
    var stale = root.querySelectorAll("[data-ltr-auto='true']");
    for (var s = 0; s < stale.length; s++) unmarkAuto(stale[s]);

    var marked = root.querySelectorAll("code, pre, kbd, samp, #sql-editor, [data-ltr='true']");
    for (var i = 0; i < marked.length; i++) markLtr(marked[i]);

    var candidates = root.querySelectorAll("td, th, span, p, li, div, label");
    for (var j = 0; j < candidates.length; j++) {
      var el = candidates[j];
      if (el.getAttribute("data-ltr") === "true") continue;
      if (el.children.length > 0) continue;
      var text = (el.textContent || "").trim();
      if (!text) continue;
      if (looksLikeSection63(text)) markAuto(el);
    }

    if (document.documentElement.dir === "rtl" && document.body) {
      wrapEmbeddedRuns(document.body);
    }
  }

  var observer = null;
  var OBSERVE = { childList: true, subtree: true, characterData: true };

  function watchDocument() {
    if (!observer) return;
    observer.observe(document.documentElement, OBSERVE);
  }

  window.datanikaApplyDocumentLocale = function (code) {
    if (!SUPPORTED[code]) code = "en";
    if (observer) observer.disconnect();
    document.documentElement.lang = code;
    document.documentElement.dir = code === "ar" ? "rtl" : "ltr";
    isolateSection63Runs(document);
    watchDocument();
  };

  window.datanikaApplyDocumentLocale(readStoredLocale());

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", function () {
      window.datanikaApplyDocumentLocale(readStoredLocale());
    });
  }

  observer = new MutationObserver(function () {
    window.datanikaApplyDocumentLocale(readStoredLocale());
  });
  watchDocument();
})();
""".strip()


def document_locale_head_components() -> list[rx.Component]:
    """Head tags that set ``lang``/``dir`` before first paint and keep §6.3 runs LTR."""
    return [
        rx.el.style(DOCUMENT_LOCALE_CSS),
        rx.script(DOCUMENT_LOCALE_JS),
    ]
