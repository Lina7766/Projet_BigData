import { execFileSync } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { existsSync, readFileSync, writeFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';

const projectDirectory = fileURLToPath(new URL('../', import.meta.url));
const envFile = new URL('../.env.grafana', import.meta.url);
const postgresContainer = 'projet_bigdata-postgres-1';
const variables = [
  'GRAFANA_TELEMETRY_PASSWORD',
  'GF_SECURITY_ADMIN_PASSWORD',
  'GF_SECURITY_SECRET_KEY',
];

function docker(args, options = {}) {
  return execFileSync('docker', args, {
    cwd: projectDirectory,
    encoding: 'utf8',
    stdio: ['pipe', 'pipe', 'inherit'],
    ...options,
  });
}

try {
  if (!existsSync(envFile)) {
    const settings = variables.map(name => `${name}=${randomBytes(32).toString('hex')}`);
    writeFileSync(envFile, settings.join('\n') + '\n', { flag: 'wx', mode: 0o600 });
  }
  const settings = readFileSync(envFile, 'utf8');
  const password = settings.match(/^GRAFANA_TELEMETRY_PASSWORD=([a-f0-9]{64})\r?$/m)?.[1];
  if (!password) throw new Error('Grafana reader password setting is missing or invalid.');

  const psql = ['exec', '-i', postgresContainer, 'psql', '-X', '-U', 'postgres',
    '-d', 'telemetry', '-v', 'ON_ERROR_STOP=1'];
  docker(psql, { input: readFileSync(new URL('readonly.sql', import.meta.url), 'utf8') });
  docker([...psql, '-c', '\\password grafana_telemetry'], { input: `${password}\n${password}\n` });

  const postgresPassword = process.env.POSTGRES_PASSWORD
    || docker(['exec', postgresContainer, 'printenv', 'POSTGRES_PASSWORD']).trim();
  if (!postgresPassword) throw new Error('Could not load the existing PostgreSQL container setting.');
  docker(['compose', '--profile', 'grafana', 'up', '-d', '--no-deps', 'grafana'], {
    env: { ...process.env, POSTGRES_PASSWORD: postgresPassword },
    stdio: 'inherit',
  });
} catch (error) {
  console.error(error.message);
  process.exitCode = 1;
}
