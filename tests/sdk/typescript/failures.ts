import * as Sentry from '@sentry/node';
import { createServer } from 'node:http';
import { once } from 'node:events';
import assert from 'node:assert/strict';

const scenario = process.env.HARNESS_SCENARIO;
if (scenario === 'uncaught-exception' || scenario === 'unhandled-rejection') {
  Sentry.init({
    dsn: process.env.SENTRY_DSN,
    release: 'sdk-harness@1', environment: 'test',
    tracesSampleRate: 0, sendDefaultPii: false,
    integrations: [Sentry.onUnhandledRejectionIntegration({ mode: 'strict' })],
    beforeSend(event) {
      console.log(JSON.stringify({ sdk: 'typescript-node', version: Sentry.SDK_VERSION, scenario, rejection_mode: 'strict', id: event.event_id }));
      return event;
    },
  });
  Sentry.setTag('harness_scenario', scenario);
  if (scenario === 'uncaught-exception') {
    setImmediate(() => { throw new Error('harness uncaught exception'); });
  } else {
    void Promise.reject(new Error('harness unhandled rejection'));
  }
} else if (scenario === 'transport-failures') {
  // Real default SDK transport; the endpoint deliberately never persists events.
  let mode: 'disconnect' | 'rate-limit' | 'accept' = 'disconnect';
  let requests = 0;
  const server = createServer((req, res) => {
    requests++;
    req.resume();
    if (mode === 'disconnect') req.socket.destroy();
    else if (mode === 'rate-limit') {
      res.writeHead(429, { 'Retry-After': '60' });
      res.end('{}');
    } else { res.writeHead(200); res.end('{}'); }
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const address = server.address();
  assert(address && typeof address !== 'string');
  const dsn = `http://test@127.0.0.1:${address.port}/1`;
  const init = () => Sentry.init({ dsn, defaultIntegrations: false, sendClientReports: false });
  try {
    init();
    Sentry.captureMessage('disconnected transport');
    const disconnectedFlush = await Sentry.flush(5000);
    // An additional observation window catches automatic immediate retry, not delayed retry.
    await new Promise(resolve => setTimeout(resolve, 300));
    assert.equal(requests, 1, 'unexpected immediate transport retry');
    await Sentry.close(5000);
    mode = 'rate-limit';
    requests = 0;
    init();
    Sentry.captureMessage('rate limited event');
    const limitedFlush = await Sentry.flush(5000);
    assert.equal(requests, 1);
    mode = 'accept';
    Sentry.captureMessage('must be suppressed during Retry-After');
    const suppressedFlush = await Sentry.flush(5000);
    assert.equal(requests, 1, 'SDK ignored Retry-After');
    await Sentry.close(5000);
    console.log(JSON.stringify({ sdk: 'typescript-node', version: Sentry.SDK_VERSION, scenario,
      disconnect: { requests: 1, immediate_retry_observed: false, observation_ms: 300, flush_completed: disconnectedFlush },
      rate_limit: { requests: requests, subsequent_event_suppressed: true, flush_completed: limitedFlush && suppressedFlush },
      delivery_acknowledged: false }));
  } finally {
    await Sentry.close(5000);
    server.closeAllConnections();
    await new Promise<void>((resolve, reject) => server.close(error => error ? reject(error) : resolve()));
  }
} else {
  throw new Error('unknown HARNESS_SCENARIO');
}
