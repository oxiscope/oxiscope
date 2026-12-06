"use client";

import { useEffect, useState } from "react";
import * as Sentry from "@sentry/browser";

let browserInit = false;

export function ClientProbe({ dsn }: { dsn: string }) {
  const [status, setStatus] = useState("booting");

  useEffect(() => {
    if (!dsn) {
      setStatus("missing-dsn");
      return;
    }
    if (!browserInit) {
      Sentry.init({
        dsn,
        tunnel: "/monitoring",
        environment: "production",
        release: "nextjs-web@1.0.0",
        integrations: [Sentry.browserTracingIntegration()],
        tracesSampleRate: 1.0,
      });
      Sentry.startSession({
        release: "nextjs-web@1.0.0",
        environment: "production",
      });
      Sentry.captureSession();
      browserInit = true;
    }
    setStatus("ready");
  }, [dsn]);

  async function triggerProbe() {
    setStatus("running");
    Sentry.captureException(new Error("NextClientHydrationError: mismatch on hero"));
    await Sentry.startSpan({ name: "ui.action.checkout_click", op: "ui.action.click" }, async () => {
      await fetch("/api/orders");
    });
    await Sentry.flush(5000);
    setStatus("flushed");
  }

  return (
    <main>
      <h1>Oxiscope Next.js + OTel + Sentry Probe</h1>
      <p data-testid="probe-status">{status}</p>
      <button id="run-probe" onClick={triggerProbe}>
        Run Browser Telemetry Probe
      </button>
    </main>
  );
}
