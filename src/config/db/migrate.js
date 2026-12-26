import fs from 'fs/promises';
import path from 'path';
import { fileURLToPath } from 'url';
import { pool } from '../db.js';
import { logger } from '../logger.js';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

async function runMigrations() {
  const migrationPath = path.join(__dirname, 'migrations', '001_create_tasks.sql');
  const sql = await fs.readFile(migrationPath, 'utf-8');

  try {
    await pool.query(sql);
    logger.info('Migration 001_create_tasks.sql applied successfully');
  } catch (err) {
    logger.error({ err }, 'Migration failed');
    process.exitCode = 1;
  } finally {
    await pool.end();
  }
}

runMigrations();    