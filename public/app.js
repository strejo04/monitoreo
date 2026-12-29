const statusPill = document.getElementById("status-pill");
const statusText = document.getElementById("status-text");
const hostValue = document.getElementById("host-value");
const protocolValue = document.getElementById("protocol-value");
const latencyValue = document.getElementById("latency-value");
const timestampValue = document.getElementById("timestamp-value");
const healthJson = document.getElementById("health-json");
const checkHealthBtn = document.getElementById("check-health-btn");

function renderEnvironment() {
  hostValue.textContent = window.location.host || "localhost";
  protocolValue.textContent = window.location.protocol.replace(":", "").toUpperCase();
}

function setStatus(state, label) {
  statusPill.classList.remove("is-ok", "is-error");
  if (state === "ok") {
    statusPill.classList.add("is-ok");
  } else if (state === "error") {
    statusPill.classList.add("is-error");
  }
  statusText.textContent = label;
}

async function runHealthCheck() {
  checkHealthBtn.disabled = true;
  setStatus("pending", "Consultando...");

  const startedAt = performance.now();
  try {
    const response = await fetch("/health", { cache: "no-store" });
    const elapsedMs = Math.round(performance.now() - startedAt);
    const bodyText = await response.text();

    latencyValue.textContent = `${elapsedMs} ms`;
    timestampValue.textContent = new Date().toLocaleTimeString();

    if (!response.ok) {
      setStatus("error", `HTTP ${response.status}`);
      healthJson.textContent = bodyText || `Error HTTP ${response.status}`;
      return;
    }

    setStatus("ok", `HTTP ${response.status} OK`);
    try {
      const parsed = JSON.parse(bodyText);
      healthJson.textContent = JSON.stringify(parsed, null, 2);
    } catch {
      healthJson.textContent = bodyText;
    }
  } catch (error) {
    const elapsedMs = Math.round(performance.now() - startedAt);
    latencyValue.textContent = `${elapsedMs} ms`;
    timestampValue.textContent = new Date().toLocaleTimeString();
    setStatus("error", "Sin respuesta");
    healthJson.textContent = error instanceof Error ? error.message : "Error de red";
  } finally {
    checkHealthBtn.disabled = false;
  }
}

renderEnvironment();
checkHealthBtn.addEventListener("click", runHealthCheck);
runHealthCheck();
