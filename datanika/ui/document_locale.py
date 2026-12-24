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
html[dir="rtl"] p,
html[dir="rtl"] li,
html[dir="rtl"] td,
html[dir="rtl"] th,
html[dir="rtl"] label {
  unicode-bidi: isolate;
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

  function isolateSection63Runs(root) {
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
  }

  var appliedLocale = "en";

  window.datanikaApplyDocumentLocale = function (code) {
    if (!SUPPORTED[code]) code = "en";
    appliedLocale = code;
    document.documentElement.lang = code;
    document.documentElement.dir = code === "ar" ? "rtl" : "ltr";
    isolateSection63Runs(document);
  };

  window.datanikaApplyDocumentLocale(readStoredLocale());

  if (document.readyState === "loading") {
    document.addEventListener("DOMContentLoaded", function () {
      window.datanikaApplyDocumentLocale(appliedLocale);
    });
  }

  var observer = new MutationObserver(function () {
    isolateSection63Runs(document);
  });
  observer.observe(document.documentElement, {
    childList: true,
    subtree: true,
    characterData: true
  });
})();
""".strip()


def document_locale_head_components() -> list[rx.Component]:
    """Head tags that set ``lang``/``dir`` before first paint and keep §6.3 runs LTR."""
    return [
        rx.el.style(DOCUMENT_LOCALE_CSS),
        rx.script(DOCUMENT_LOCALE_JS),
    ]
