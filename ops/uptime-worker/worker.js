const DEFAULT_TIMEOUT_MS = 10_000;
const WEBHOOK_TIMEOUT_MS = 10_000;

function parseTimeoutMs(raw) {
  if (raw === undefined || raw === null || String(raw).trim() === "") {
    return DEFAULT_TIMEOUT_MS;
  }
  const value = Number(raw);
  if (!Number.isFinite(value) || value <= 0) {
    throw new Error("HEALTH_TIMEOUT_MS must be a positive number");
  }
  return Math.floor(value);
}

function parseHttpUrl(raw, name, { requireHttps }) {
  const url = new URL(String(raw || "").trim());
  const allowed = requireHttps ? ["https:"] : ["https:", "http:"];
  if (!allowed.includes(url.protocol)) {
    throw new Error(`${name} must use ${allowed.join(" or ")}`);
  }
  return url.toString();
}

async function probeHealth(healthUrl, timeoutMs) {
  const startedAt = Date.now();
  let response;
  try {
    response = await fetch(healthUrl, {
      method: "GET",
      headers: {
        Accept: "application/json",
        "Cache-Control": "no-cache",
        "User-Agent": "ztm-uptime-worker",
      },
      redirect: "manual",
      signal: AbortSignal.timeout(timeoutMs),
    });
  } catch (error) {
    const isTimeout = error instanceof DOMException && error.name === "TimeoutError";
    return {
      ok: false,
      failure: isTimeout ? "timeout" : "fetch_error",
      httpStatus: null,
      reason: null,
      exportedAt: null,
      latencyMs: Date.now() - startedAt,
    };
  }

  let body = null;
  try {
    body = await response.json();
  } catch {
    body = null;
  }

  const latencyMs = Date.now() - startedAt;
  const statusField = body && typeof body === "object" ? body.status : null;
  const reason = body && typeof body === "object" && typeof body.reason === "string" ? body.reason : null;
  const exportedAt =
    body && typeof body === "object" && typeof body.exported_at === "string" ? body.exported_at : null;

  if (response.status === 200 && statusField === "ok") {
    return { ok: true, failure: null, httpStatus: 200, reason: null, exportedAt, latencyMs };
  }

  return {
    ok: false,
    failure: response.status === 200 ? "invalid_body" : "http_error",
    httpStatus: response.status,
    reason,
    exportedAt,
    latencyMs,
  };
}

async function sendWebhook(webhookUrl, payload) {
  const response = await fetch(webhookUrl, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
    redirect: "error",
    signal: AbortSignal.timeout(WEBHOOK_TIMEOUT_MS),
  });
  if (!response.ok) {
    throw new Error(`Alert webhook returned HTTP ${response.status}`);
  }
}

export default {
  async scheduled(_controller, env) {
    const healthUrl = parseHttpUrl(env.HEALTH_URL, "HEALTH_URL", { requireHttps: false });
    const timeoutMs = parseTimeoutMs(env.HEALTH_TIMEOUT_MS);
    const checkedAt = new Date().toISOString();
    const result = await probeHealth(healthUrl, timeoutMs);

    if (result.ok) {
      return;
    }

    const alert = {
      service: "ztm-frontend",
      event: "health_check_failed",
      health_url: healthUrl,
      checked_at: checkedAt,
      failure: result.failure,
      http_status: result.httpStatus,
      reason: result.reason,
      exported_at: result.exportedAt,
      latency_ms: result.latencyMs,
    };

    if (!env.WEBHOOK_URL || !String(env.WEBHOOK_URL).trim()) {
      console.error("Health check failed (WEBHOOK_URL unset):", JSON.stringify(alert));
      return;
    }

    const webhookUrl = parseHttpUrl(env.WEBHOOK_URL, "WEBHOOK_URL", { requireHttps: true });
    try {
      await sendWebhook(webhookUrl, alert);
    } catch {
      // Do not log exception details that may contain a private webhook URL.
      console.error("Health check failed and webhook delivery failed:", JSON.stringify(alert));
    }
  },
};
