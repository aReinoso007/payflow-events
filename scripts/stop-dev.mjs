import { execSync } from 'node:child_process';
import { APP_PORTS } from './config.mjs';

const ports = [...new Set(Object.values(APP_PORTS))];
let stopped = 0;

for (const port of ports) {
  try {
    const pids = execSync(`lsof -ti tcp:${port} -sTCP:LISTEN`, {
      encoding: 'utf8',
      stdio: ['pipe', 'pipe', 'ignore'],
    }).trim();

    if (!pids) {
      continue;
    }

    for (const pid of pids.split('\n').filter(Boolean)) {
      execSync(`kill -TERM ${pid}`, { stdio: 'ignore' });
      stopped += 1;
      console.log(`Stopped process ${pid} on port ${port}`);
    }
  } catch {
    // Nothing listening on this port.
  }
}

try {
  execSync('pkill -f "turbo run dev"', { stdio: 'ignore' });
} catch {
  // Turbo may not be running.
}

if (stopped === 0) {
  console.log('No dev servers were running.');
} else {
  console.log(`Stopped ${stopped} dev server process(es).`);
}
