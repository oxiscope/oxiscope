import { NextResponse } from "next/server";
import { Sentry, ensureServerSentry } from "../../../lib/sentry-server";

class NextCheckoutError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "NextCheckoutError";
  }
}

export async function POST(req: Request) {
  ensureServerSentry();
  const url = new URL(req.url);
  const shouldFail = url.searchParams.get("fail") === "1";

  let statusCode = 200;
  let capturedId: string | undefined;
  let traceId: string | undefined;

  await Sentry.startSpan(
    { name: "POST /api/checkout", op: "http.server", forceTransaction: true },
    async (span) => {
      traceId = span.spanContext().traceId;
      await Sentry.startSpan(
        { name: "POST https://stripe.example.test/v1/charges", op: "http.client" },
        async () => {
          await new Promise((r) => setTimeout(r, 5));
        }
      );
      if (shouldFail) {
        statusCode = 500;
        span.setStatus({ code: 2, message: "internal_error" });
        const attempt = url.searchParams.get("ref") || "1";
        const err = new NextCheckoutError(`stripe payment intent 504 timeout (ref=${attempt})`);
        capturedId = Sentry.captureException(err);
      }
    }
  );
  await Sentry.flush(2000);
  if (statusCode === 500) {
    return NextResponse.json({ error: "checkout failed", eventId: capturedId, traceId }, { status: 500 });
  }
  return NextResponse.json({ ok: true, traceId });
}
