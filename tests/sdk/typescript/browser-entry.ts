import * as Sentry from '@sentry/browser';
// Executed in Chromium, not Node: exercises browser transport, Origin and CORS.
(window as any).sendEvents = async (dsn: string) => {
  Sentry.init({ dsn, release: 'sdk-harness@1', environment: 'test', tracesSampleRate: 0, sendDefaultPii: false });
  Sentry.setTag('harness', 'typescript-browser');
  Sentry.setContext('harness', { runtime: 'browser', unicode: '部署測試' });
  Sentry.addBreadcrumb({ category: 'harness', message: 'before capture', level: 'info' });
  const ids: string[] = [];
  Sentry.withScope(scope => {
    scope.setFingerprint(['harness-browser-error']);
    for (let i = 0; i < 2; i++) ids.push(Sentry.captureException(new Error(`browser failure ${i}`)));
  });
  ids.push(Sentry.captureMessage('browser harness message', 'warning'));
  if (!await Sentry.flush(10000)) throw new Error('SDK flush timed out');
  await Sentry.close(10000);
  return { sdk: 'typescript-browser', version: Sentry.SDK_VERSION, ids, runtime: navigator.userAgent };
};
