import { Router } from 'express';
import {
  scheduleTask,
  fetchTask,
  fetchTasks,
  removeTask,
  manualRetryTask,
} from '../controllers/taskController.js';

const router = Router();

router.post('/', scheduleTask);
router.get('/', fetchTasks);
router.get('/:id', fetchTask);
router.delete('/:id', removeTask);
router.post('/:id/retry', manualRetryTask);

export default router;