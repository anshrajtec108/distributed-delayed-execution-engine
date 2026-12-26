import express from 'express';
import { checkDbConnection } from './config/db.js';
import { logger } from './config/logger.js';
import taskRoutes from './routes/taskRoutes.js';

const app = express();

// Parse incoming JSON request bodies
app.use(express.json());

// Basic liveness check
app.get('/health', (req, res) => {
  res.status(200).json({
    status: 'ok',
    uptime: process.uptime(),
    timestamp: new Date().toISOString(),
  });
});

// Readiness: can the server talk to PostgreSQL?
app.get('/ready', async (req, res) => {
  try {
    await checkDbConnection();
    res.status(200).json({ status: 'ready', database: 'connected' });
  } catch (err) {
    logger.error({ err }, 'Readiness check failed');
    res.status(503).json({ status: 'not_ready', database: 'disconnected' });
  }
});

app.use('/api/tasks', taskRoutes);

// Centralized error handler (must have 4 arguments)
app.use((err, req, res, next) => {
  logger.error({ err, path: req.path }, 'Unhandled request error');
  res.status(500).json({ error: 'Internal server error' });
});

export default app;