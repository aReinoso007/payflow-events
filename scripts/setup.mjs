import { copyFileSync, existsSync } from 'node:fs';
import { execSync } from 'node:child_process';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { PRISMA_SERVICES, SERVICE_DIRS } from './config.mjs';

const root = dirname(dirname(fileURLToPath(import.meta.url)));

for (const dir of SERVICE_DIRS) {
  const envExample = join(root, dir, '.env.example');
  const envFile = join(root, dir, '.env');

  if (!existsSync(envExample)) {
    continue;
  }

  if (!existsSync(envFile)) {
    copyFileSync(envExample, envFile);
    console.log(`Created ${dir}/.env from .env.example`);
  }
}

console.log('Initializing Kafka topics...');
await import('./kafka-init.mjs');

for (const dir of PRISMA_SERVICES) {
  console.log(`Generating Prisma client for ${dir}...`);
  execSync(`npm run prisma:generate --workspace=${dir}`, {
    cwd: root,
    stdio: 'inherit',
  });

  console.log(`Applying database schema for ${dir}...`);
  execSync('npx prisma db push --skip-generate', {
    cwd: join(root, dir),
    stdio: 'inherit',
  });
}

console.log('Setup complete.');
