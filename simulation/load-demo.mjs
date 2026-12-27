import { execFileSync, spawn } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { once } from 'node:events';
import { existsSync } from 'node:fs';
import { createInterface } from 'node:readline';
import { setTimeout } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';

const projectDirectory = fileURLToPath(new URL('../', import.meta.url));
const envFile = fileURLToPath(new URL('../.env', import.meta.url));
const simulatorPath = fileURLToPath(new URL('./simulate.mjs', import.meta.url));
const scenario = process.argv[2] ?? 'baseline';
const mode = process.argv[3] ?? 'batch';
const duration = Number(process.argv[4] ?? 120);
if (!['baseline', 'mitigated'].includes(scenario) || !['batch', 'live'].includes(mode)
    || !Number.isInteger(duration) || duration < 1 || duration > 120
    || (mode === 'batch' && process.argv.length > 4) || process.argv.length > 5) {
  console.error('Usage: node load-demo.mjs [baseline|mitigated] [batch|live [seconds]]');
  process.exit(1);
}
const readings = execFileSync(process.execPath, [simulatorPath, scenario], {
  encoding: 'utf8',
}).trimEnd().split('\n');
const broadcastId = mode === 'live' ? `live-${scenario}-${randomUUID()}` : `demo-${scenario}`;

function insertBatch(rows) {
  const csv = rows.map(reading => {
    const row = JSON.stringify({ ...JSON.parse(reading), broadcast_id: broadcastId });
    return '"' + row.replaceAll('"', '""') + '"';
  }).join('\n');
  return `BEGIN;
CREATE TEMP TABLE demo_readings (reading jsonb) ON COMMIT DROP;
COPY demo_readings FROM STDIN WITH (FORMAT csv);
${csv}
\\.
INSERT INTO public.telemetry (
    broadcast_id, stream_id, priority, elapsed_s, link_capacity_kbps,
    target_kbps, received_kbps, packet_loss_ratio, buffer_ms, freeze_ms
)
SELECT r.broadcast_id, r.stream_id, r.priority, r.elapsed_s, r.link_capacity_kbps,
       r.target_kbps, r.received_kbps, r.packet_loss_ratio, r.buffer_ms, r.freeze_ms
FROM demo_readings
CROSS JOIN LATERAL jsonb_populate_record(NULL::public.telemetry, reading) AS r
ON CONFLICT (broadcast_id, stream_id, elapsed_s) DO NOTHING;
COMMIT;
`;
}

const summary = `
SELECT broadcast_id, count(*) AS readings,
       sum(freeze_ms) FILTER (WHERE priority = 'primary') / 1000.0 AS primary_freeze_seconds
FROM public.telemetry
WHERE broadcast_id = '${broadcastId}'
GROUP BY broadcast_id
ORDER BY broadcast_id;
`;
if (existsSync(envFile)) process.loadEnvFile(envFile);
const password = process.env.SIMULATOR_DB_PASSWORD;
if (!password) {
  console.error('Set up the simulator database role with node infra/postgres/setup-roles.mjs.');
  process.exit(1);
}
const database = spawn('docker', [
  'compose', 'exec', '-T', '-e', 'PGPASSWORD', 'postgres', 'psql',
  '-X', '-h', 'postgres', '-U', 'telemetry_simulator',
  '-d', 'telemetry', '-v', 'ON_ERROR_STOP=1',
], { cwd: projectDirectory, env: { ...process.env, PGPASSWORD: password }, stdio: ['pipe', 'pipe', 'inherit'] });
const output = createInterface({ input: database.stdout })[Symbol.asyncIterator]();
const stopped = new AbortController();
const closed = once(database, 'close').catch(error => {
  console.error(error.message);
  stopped.abort();
  return [1];
});
database.once('exit', () => stopped.abort());
database.stdin.on('error', () => stopped.abort());

try {
  console.log(`Broadcast: ${broadcastId}`);
  if (mode === 'live') {
    for (let second = 0; second < duration; second++) {
      if (second > 0) await setTimeout(1000, undefined, { signal: stopped.signal });
      database.stdin.write(insertBatch(readings.slice(second * 3, second * 3 + 3)));
      // Wait for psql to confirm the commit before starting the next interval.
      for (;;) {
        const line = await output.next();
        if (line.done) throw new Error('PostgreSQL closed before confirming the commit');
        console.log(line.value);
        if (line.value === 'COMMIT') break;
      }
    }
  } else {
    database.stdin.write(insertBatch(readings));
  }
  database.stdin.end(summary);
  for await (const line of { [Symbol.asyncIterator]: () => output }) console.log(line);
  const [code] = await closed;
  process.exitCode = code ?? 1;
} catch (error) {
  if (error.name !== 'AbortError') console.error(error.message);
  process.exitCode = 1;
}
