import { NextResponse } from "next/server";
import { Sentry, ensureServerSentry } from "../../../lib/sentry-server";

export async function GET() {
  ensureServerSentry();
  const orders = await Sentry.startSpan(
    { name: "GET /api/orders", op: "http.server", forceTransaction: true },
    async () => {
      const rows: Array<{ id: number; sku: string }> = [];
      for (let i = 1; i <= 8; i++) {
        await Sentry.startSpan(
          {
            name: `SELECT "products".* FROM "products" WHERE "products"."id" = ${i} LIMIT 1`,
            op: "db.prisma",
            attributes: {
              "db.system": "postgresql",
              "code.filepath": "app/api/orders/route.ts",
              "code.lineno": 16,
            },
          },
          async () => {
            await new Promise((r) => setTimeout(r, 1));
            rows.push({ id: i, sku: `SKU-${i}` });
          }
        );
      }
      await Sentry.startSpan(
        { name: "POST https://inventory.example.test/reserve", op: "http.client" },
        async () => {
          await new Promise((r) => setTimeout(r, 2));
        }
      );
      return rows;
    }
  );
  await Sentry.flush(2000);
  return NextResponse.json({ orders });
}
