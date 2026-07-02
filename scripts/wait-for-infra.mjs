import net from 'node:net';
import { INFRA_CHECKS } from './config.mjs';

function waitForPort(host, port, timeoutMs = 90_000) {
  return new Promise((resolve, reject) => {
    const startedAt = Date.now();

    const attempt = () => {
      const socket = net.createConnection({ host, port }, () => {
        socket.end();
        resolve();
      });

      socket.on('error', () => {
        socket.destroy();
        if (Date.now() - startedAt > timeoutMs) {
          reject(new Error(`Timed out waiting for ${host}:${port}`));
          return;
        }
        setTimeout(attempt, 500);
      });
    };

    attempt();
  });
}

for (const check of INFRA_CHECKS) {
  process.stdout.write(`Waiting for ${check.label} (${check.host}:${check.port})...`);
  await waitForPort(check.host, check.port);
  process.stdout.write(' ready\n');
}

console.log('Infrastructure is up.');
