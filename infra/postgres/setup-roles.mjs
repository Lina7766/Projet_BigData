import { execFileSync } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { appendFileSync, existsSync, readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { parseEnv } from 'node:util';

const directory = fileURLToPath(new URL('../../', import.meta.url));
const envFile = new URL('../../.env', import.meta.url);
const services = {
  SIMULATOR_DB_PASSWORD: 'telemetry_simulator',
  DEBEZIUM_DB_PASSWORD: 'telemetry_debezium',
  REPORTING_DB_PASSWORD: 'telemetry_reporting',
  AIRFLOW_DB_PASSWORD: 'telemetry_airflow',
  LIVE_DB_PASSWORD: 'telemetry_live',
  SUPERSET_DB_PASSWORD: 'telemetry_superset',
};

const psql = ['compose', 'exec', '-T', 'postgres', 'psql', '-X', '-U', 'postgres',
  '-d', 'telemetry', '-v', 'ON_ERROR_STOP=1'];

function runSql(args, input) {
  execFileSync('docker', [...psql, ...args], {
    cwd: directory, input, stdio: ['pipe', 'ignore', 'inherit'],
  });
}

try {
  const original = existsSync(envFile) ? readFileSync(envFile, 'utf8') : '';
  const settings = parseEnv(original);
  const additions = [];
  for (const variable of Object.keys(services)) {
    if (!Object.hasOwn(settings, variable)) {
      settings[variable] = randomBytes(32).toString('hex');
      additions.push(`${variable}=${settings[variable]}`);
    }
    if (!/^[a-f0-9]{64}$/.test(settings[variable])) {
      throw new Error(`${variable} must contain a generated 64-character hexadecimal password.`);
    }
    if (variable in process.env && process.env[variable] !== settings[variable]) {
      throw new Error(`Remove the shell override for ${variable} before applying the local roles.`);
    }
  }
  if (additions.length) {
    const separator = original && !original.endsWith('\n') ? '\n' : '';
    appendFileSync(envFile, separator + additions.join('\n') + '\n', { mode: 0o600 });
  }

  const schema = ['analytics.sql', 'live_scoring.sql', 'service_roles.sql']
    .map(file => readFileSync(new URL(file, import.meta.url), 'utf8')).join('\n');
  runSql(['--single-transaction', '-f', '-'], schema);
  for (const [variable, role] of Object.entries(services)) {
    const password = settings[variable];
    runSql(['-c', `\\password ${role}`], `${password}\n${password}\n`);
  }
  console.log('PostgreSQL service roles configured.');
} catch (error) {
  console.error(error.message);
  process.exitCode = 1;
}
