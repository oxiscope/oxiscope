// Usage: node tests/capacity/summarize-index-budget.mjs MATRIX_DIR > summary.json
import { readFileSync, readdirSync, existsSync } from 'node:fs';
import { join, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { capacityReport, metrics, resources, snapshot } from './summarize.mjs';
import { phaseReport } from './phases.mjs';

export function summarizeMatrix(directory) {
  const read = (path) => readFileSync(path, 'utf8');
  const memoryPath = join(directory, 'memory.csv');
  const rows = existsSync(memoryPath) ? metrics(read(memoryPath)) : [];
  const cases = readdirSync(directory, { withFileTypes: true })
    .filter((entry) => entry.isDirectory()).sort((a, b) => a.name.localeCompare(b.name))
    .map(({ name }) => {
      const dir = join(directory, name);
      const parseErrors = [];
      const json = (file) => {
        if (!existsSync(join(dir, file))) return null;
        try { return JSON.parse(read(join(dir, file))); }
        catch (error) {
          if (!(error instanceof SyntaxError)) throw error;
          parseErrors.push({ file, error: 'invalid_json' });
          return null;
        }
      };
      const settings = json('settings.json');
      const report = json('report.json');
      const warmup = json('warmup.json');
      const status = existsSync(join(dir, 'attempt-status.txt')) ? read(join(dir, 'attempt-status.txt')).trim() : 'missing';
      const result = {
        name, settings, attempt_status: status, parse_errors: parseErrors,
        report_status: report?.status ?? (parseErrors.some((e) => e.file === 'report.json') ? 'invalid_json' : 'missing'),
        warmup: warmup ? { status: warmup.status, ...capacityReport(warmup), load: warmup.load } : null,
      };
      if (report) {
        Object.assign(result, capacityReport(report), { load: report.load, verification: report.verification });
        result.phased_load = phaseReport(report, settings?.phases);
        if (settings && (settings.rate !== report.settings.rate || settings.seconds !== report.settings.seconds
          || settings.payload_padding_bytes !== report.settings.payload_padding_bytes)) throw new Error(`${name}: settings mismatch`);
        // New scheduling experiments report effective server configuration. Older
        // byte-budget reports predate this API and remain readable.
        if (settings?.index_catch_up !== undefined) {
          if (typeof settings.index_catch_up !== 'boolean') throw new Error(`${name}: invalid catch-up setting`);
          for (const [field, max] of [['index_batch_bytes', 4194304], ['index_delay_ms', 60000], ['queue_max_bytes', Number.MAX_SAFE_INTEGER]]) {
            if (!Number.isSafeInteger(settings[field]) || settings[field] < 1 || settings[field] > max) throw new Error(`${name}: invalid ${field}`);
          }
          result.server_settings_verified = Boolean(warmup);
          for (const phase of [warmup, report].filter(Boolean)) {
            const queue = phase?.initial_queue;
            if (!queue || queue.index_catch_up !== settings.index_catch_up
              || queue.index_batch_bytes !== settings.index_batch_bytes
              || queue.index_delay_ms !== settings.index_delay_ms
              || queue.max_pending_bytes !== settings.queue_max_bytes) throw new Error(`${name}: effective server settings mismatch`);
          }
        }
        result.initial_indexed_matches_warmup = warmup?.final_queue && report.initial_queue
          ? warmup.final_queue.indexed_events === report.initial_queue.indexed_events : null;
      }
      const before = join(dir, 'guest-before.txt');
      const after = join(dir, 'guest-after.txt');
      result.resources = existsSync(before) && existsSync(after)
        ? resources(snapshot(read(before)), snapshot(read(after)), rows) : null;
      return result;
    });
  return {
    schema_version: 1,
    methodology: {
      comparison: 'Each attempt retained separately; missing/failed reports remain visible. No pooled latency percentiles.',
      resources: 'Guest snapshot bracket includes HTTP load, drain, sampled readback and collection overhead. Memory is sampled by guest epoch and stable server PID; transients may be missed.',
      disk: 'Guest block-layer bytes, not physical host writes. Host cache and VMM memory are outside the guest memory limit.',
      verification: 'Count reconciliation requires exclusive use; event readback samples only the first up to 100 ACK completions.',
      recovery: 'drain_seconds starts after outstanding HTTP tasks and the after-load queue query complete; it is not time from the final scheduled send.',
    },
    cases,
  };
}
if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  if (process.argv.length !== 3) throw new Error('usage: summarize-index-budget.mjs MATRIX_DIR');
  console.log(JSON.stringify(summarizeMatrix(resolve(process.argv[2])), null, 2));
}
