import { ClientProbe } from "./ClientProbe";

export const dynamic = "force-dynamic";

export default function HomePage() {
  const dsn = process.env.SENTRY_DSN || "";
  return <ClientProbe dsn={dsn} />;
}
