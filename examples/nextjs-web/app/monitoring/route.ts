export async function POST(req: Request) {
  const oxiscopeUrl = process.env.OXISCOPE_URL;
  if (!oxiscopeUrl) {
    return new Response(JSON.stringify({ error: "OXISCOPE_URL not set" }), { status: 500 });
  }
  const body = await req.arrayBuffer();
  const headers: Record<string, string> = {};
  const ct = req.headers.get("content-type");
  if (ct) headers["content-type"] = ct;
  const ce = req.headers.get("content-encoding");
  if (ce) headers["content-encoding"] = ce;

  const upstream = await fetch(`${oxiscopeUrl}/api/tunnel`, {
    method: "POST",
    headers,
    body,
  });
  const text = await upstream.text();
  return new Response(text, {
    status: upstream.status,
    headers: { "content-type": "application/json" },
  });
}
