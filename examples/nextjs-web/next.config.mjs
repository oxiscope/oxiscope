/** @type {import('next').NextConfig} */
const nextConfig = {
  serverExternalPackages: [
    "@sentry/node",
    "@opentelemetry/api",
    "@opentelemetry/sdk-trace-base",
    "@opentelemetry/resources",
    "@opentelemetry/exporter-trace-otlp-proto",
    "@opentelemetry/exporter-trace-otlp-http",
  ],
};

export default nextConfig;
