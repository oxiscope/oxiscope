import * as Sentry from '@sentry/node';
const dsn = process.env.SENTRY_DSN;
if (!dsn) throw new Error('SENTRY_DSN required');
Sentry.init({ dsn, release: 'sdk-harness@1', environment: 'test', tracesSampleRate: 0, sendDefaultPii: false });
Sentry.setTag('harness', 'typescript-node');
Sentry.setContext('harness', { runtime: 'node', unicode: '部署測試' });
Sentry.addBreadcrumb({ category: 'harness', message: 'before capture', level: 'info' });
const ids: string[] = [];
Sentry.withScope(scope => {
  scope.setFingerprint(['harness-node-error']);
  for (let i = 0; i < 2; i++) ids.push(Sentry.captureException(new Error(`node failure ${i}`, { cause: new Error(`root cause ${i}`) })));
});
ids.push(Sentry.captureMessage('node harness message', 'warning'));
if (!await Sentry.close(10000)) throw new Error('SDK flush timed out');
console.log(JSON.stringify({ sdk: 'typescript-node', version: Sentry.SDK_VERSION, ids, runtime: process.version }));
