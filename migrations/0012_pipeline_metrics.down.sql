DROP TRIGGER record_task_attempt ON transcode_tasks;
DROP FUNCTION record_task_attempt();
DROP INDEX idx_online_heartbeat;
DROP INDEX idx_agent_finished;
DROP TABLE task_attempts;
