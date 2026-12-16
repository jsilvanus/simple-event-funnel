"""Root landing page: Tunnus SSO sign-in that leads into the Admin UI.

The page works both at a domain root and under a path prefix (e.g. /sieve behind
Traefik StripPrefix). All links and OAuth redirect URIs are built from the browser's
own location, never from absolute paths, so the prefix is preserved.
"""
import json
from typing import Any, Dict

ROOT_PAGE_TEMPLATE = """<!DOCTYPE html>
<html lang="fi">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>SiEvE — simple-event-funnel</title>
  <style>
    body { font-family: system-ui, -apple-system, sans-serif; margin: 3rem auto; max-width: 600px; padding: 0 1rem; line-height: 1.6; color: #1f2328; }
    a { color: #0b57d0; font-weight: 600; }
    ul { padding-left: 1.25rem; }
    li { margin-bottom: 0.5rem; }
    button { font: inherit; font-weight: 600; padding: 0.6rem 1.1rem; border-radius: 6px; border: 0; background: #0b57d0; color: #fff; cursor: pointer; }
    button:disabled { opacity: 0.6; cursor: default; }
    .error { color: #b42318; min-height: 1.5em; }
    .hint { color: #59636e; font-size: 0.9rem; }
  </style>
</head>
<body>
  <h1>SiEvE (simple-event-funnel)</h1>
  <p>Multi-tenant event funnel for Katrina and Kirkon tapahtumat.</p>

  <section id="sso-section" hidden>
    <p>Kirjaudu seurakunnan Tunnus-tunnuksilla.</p>
    <p><button type="button" id="sso-login-btn">Kirjaudu Tunnuksella</button></p>
  </section>

  <section id="signed-in-section" hidden>
    <p>Olet kirjautunut sisään Tunnuksella. Valitse näkymä:</p>
    <p style="display:flex;gap:0.75rem;flex-wrap:wrap;align-items:center;">
      <button type="button" id="enter-parish-btn">Seurakuntanäkymä (Parish Dashboard)</button>
      <button type="button" id="enter-admin-btn">Hallintanäkymä (Admin Dashboard)</button>
      <button type="button" id="sso-logout-btn" style="background:#59636e;">Kirjaudu ulos</button>
    </p>
  </section>

  <section id="sso-disabled" hidden>
    <p class="hint">Tunnus-kirjautuminen ei ole käytössä tällä palvelimella.</p>
  </section>

  <p id="root-error" class="error" role="alert"></p>

  <ul>
    <li><a id="link-parish" href="#">Seurakuntanäkymä (/parish)</a></li>
    <li><a id="link-admin" href="#">Hallintanäkymä (/admin)</a></li>
    <li><a id="link-docs" href="#">API-dokumentaatio (/docs)</a></li>
    <li><a id="link-health" href="#">Terveystarkistus (/health)</a></li>
    <li><a id="link-tenants" href="#">Julkiset tenantit (/api/v1/tenants)</a></li>
  </ul>

  <script>
  (() => {
    const OIDC = __OIDC_CONFIG__;
    const TOKEN_KEY = "sieve_admin_oidc_token";
    const PKCE_VERIFIER_KEY = "sieve_pkce_verifier";
    const PKCE_STATE_KEY = "sieve_pkce_state";

    // Base path without trailing slash: "" at a domain root, "/sieve" under a prefix.
    const basePath = window.location.pathname.replace(/\\/+$/, "").replace(/\\/(admin|docs)$/, "");
    const rootUri = `${window.location.origin}${basePath}/`;
    const path = (p) => `${basePath}${p}`;

    document.getElementById("link-parish").href = path("/parish");
    document.getElementById("link-admin").href = path("/admin");
    document.getElementById("link-docs").href = path("/docs");
    document.getElementById("link-health").href = path("/health");
    document.getElementById("link-tenants").href = path("/api/v1/tenants");

    document.getElementById("enter-parish-btn").addEventListener("click", () => {
      window.location.assign(path("/parish"));
    });
    document.getElementById("enter-admin-btn").addEventListener("click", () => {
      window.location.assign(path("/admin"));
    });
    document.getElementById("sso-logout-btn").addEventListener("click", () => {
      sessionStorage.removeItem(TOKEN_KEY);
      sessionStorage.removeItem("sieve_parish_token");
      document.getElementById("signed-in-section").hidden = true;
      document.getElementById("sso-section").hidden = false;
    });

    const errorEl = document.getElementById("root-error");
    const btn = document.getElementById("sso-login-btn");

    function base64UrlEncode(bytes) {
      let s = "";
      for (const b of bytes) s += String.fromCharCode(b);
      return btoa(s).replace(/\\+/g, "-").replace(/\\//g, "_").replace(/=+$/, "");
    }

    async function pkcePair() {
      const verifierBytes = new Uint8Array(32);
      crypto.getRandomValues(verifierBytes);
      const verifier = base64UrlEncode(verifierBytes);
      const digest = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(verifier));
      return { verifier, challenge: base64UrlEncode(new Uint8Array(digest)) };
    }

    async function discovery(issuer) {
      const res = await fetch(`${issuer.replace(/\\/+$/, "")}/.well-known/openid-configuration`);
      if (!res.ok) throw new Error(`OIDC discovery failed (HTTP ${res.status})`);
      return res.json();
    }

    function showError(msg) {
      errorEl.textContent = msg;
    }

    async function handleCallback(params) {
      if (params.get("error")) {
        return params.get("error_description") || `OIDC login error: ${params.get("error")}`;
      }
      const code = params.get("code");
      const state = params.get("state");
      const expectedState = sessionStorage.getItem(PKCE_STATE_KEY);
      const verifier = sessionStorage.getItem(PKCE_VERIFIER_KEY);
      sessionStorage.removeItem(PKCE_STATE_KEY);
      sessionStorage.removeItem(PKCE_VERIFIER_KEY);
      if (!expectedState || !verifier || state !== expectedState) {
        return "Kirjautumisen tila ei täsmää. Yritä uudelleen.";
      }
      const disc = await discovery(OIDC.issuer);
      const body = new URLSearchParams({
        grant_type: "authorization_code",
        code,
        redirect_uri: rootUri,
        client_id: OIDC.client_id,
        code_verifier: verifier,
      });
      const res = await fetch(disc.token_endpoint, {
        method: "POST",
        headers: { "Content-Type": "application/x-www-form-urlencoded" },
        body,
      });
      const data = await res.json();
      if (!res.ok) return data.error_description || data.error || "Tunnus-tokenin vaihto epäonnistui.";
      const token = data.id_token || data.access_token;
      if (!token) return "Tunnus ei palauttanut tokenia.";
      sessionStorage.setItem(TOKEN_KEY, token);
      return null;
    }

    async function start() {
      if (!OIDC.enabled) {
        document.getElementById("sso-disabled").hidden = false;
        return;
      }
      const params = new URLSearchParams(window.location.search);
      if (params.has("code") || params.has("error")) {
        // Clean the address bar before anything else so codes are not kept in history.
        window.history.replaceState({}, document.title, `${basePath}/`);
        try {
          const err = await handleCallback(params);
          if (err) {
            showError(err);
            document.getElementById("sso-section").hidden = false;
            return;
          }
          const nextPath = sessionStorage.getItem("sieve_post_login_next");
          sessionStorage.removeItem("sieve_post_login_next");
          if (nextPath && nextPath.startsWith("/")) {
            window.location.replace(nextPath);
            return;
          }
          document.getElementById("signed-in-section").hidden = false;
        } catch (e) {
          showError(`Kirjautuminen epäonnistui: ${e.message}`);
          document.getElementById("sso-section").hidden = false;
        }
        return;
      }
      if (sessionStorage.getItem(TOKEN_KEY)) {
        document.getElementById("signed-in-section").hidden = false;
        return;
      }
      document.getElementById("sso-section").hidden = false;
    }

    btn.addEventListener("click", async () => {
      btn.disabled = true;
      showError("");
      try {
        const disc = await discovery(OIDC.issuer);
        const { verifier, challenge } = await pkcePair();
        const stateBytes = new Uint8Array(16);
        crypto.getRandomValues(stateBytes);
        const state = base64UrlEncode(stateBytes);
        sessionStorage.setItem(PKCE_VERIFIER_KEY, verifier);
        sessionStorage.setItem(PKCE_STATE_KEY, state);
        const url = new URL(disc.authorization_endpoint);
        url.searchParams.set("response_type", "code");
        url.searchParams.set("client_id", OIDC.client_id);
        url.searchParams.set("redirect_uri", rootUri);
        url.searchParams.set("scope", OIDC.scopes || "openid profile email groups");
        url.searchParams.set("state", state);
        url.searchParams.set("code_challenge", challenge);
        url.searchParams.set("code_challenge_method", "S256");
        window.location.assign(url.toString());
      } catch (e) {
        showError(`Kirjautuminen epäonnistui: ${e.message}`);
        btn.disabled = false;
      }
    });

    start();
  })();
  </script>
</body>
</html>
"""


def render_root_page(oidc_cfg: Dict[str, Any]) -> str:
    """Renders the root page. Only public OIDC client settings are embedded, never secrets."""
    public = {
        "enabled": bool(oidc_cfg.get("enabled")),
        "issuer": oidc_cfg.get("issuer") if oidc_cfg.get("enabled") else None,
        "client_id": oidc_cfg.get("client_id") if oidc_cfg.get("enabled") else None,
        "scopes": oidc_cfg.get("scopes") if oidc_cfg.get("enabled") else None,
    }
    # Escape "<" so a value can never close the script element.
    payload = json.dumps(public).replace("<", "\\u003c")
    return ROOT_PAGE_TEMPLATE.replace("__OIDC_CONFIG__", payload)
