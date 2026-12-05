
USE pipelinepulse;

-- RELIABILITY

-- **Q1. Which pipelines fail most, and do failed runs stop early (fail fast)?
CREATE OR REPLACE VIEW v_reliability AS
SELECT p.PipelineName                                                                  AS `Pipeline Name`,
       COUNT(*)                                                                        AS `Total Runs`,
       ROUND(100 * AVG(r.RunStatus = 'FAILURE'), 1)                                    AS `Failure Rate (%)`,
       ROUND(AVG(CASE WHEN r.RunStatus = 'SUCCESS' THEN DurationSeconds END) / 60, 1) AS `Avg Successful Run (min)`,
       ROUND(AVG(CASE WHEN r.RunStatus = 'FAILURE' THEN DurationSeconds END) / 60, 1) AS `Avg Failed Run (min)`
FROM v_pipeline_run r
JOIN PIPELINE p USING (PipelineID)
GROUP BY p.PipelineName
HAVING SUM(r.RunStatus = 'FAILURE') > 0
ORDER BY `Failure Rate (%)` DESC;
SELECT * FROM v_reliability;

-- Q2. Is reliability getting better or worse month by month?
CREATE OR REPLACE VIEW v_monthly_trend AS
SELECT DATE_FORMAT(StartTime, '%Y-%m')            AS `Month`,
       COUNT(*)                                   AS `Total Runs`,
       ROUND(100 * AVG(RunStatus = 'FAILURE'), 1) AS `Failure Rate (%)`
FROM PIPELINE_RUN
GROUP BY `Month`
ORDER BY `Month`;
SELECT * FROM v_monthly_trend;

-- *Q3. Which checks are flaky?
CREATE OR REPLACE VIEW v_flaky_checks AS
WITH s AS (
    SELECT c.CheckID, c.PipelineID, c.ResultStatus,
           LAG(c.ResultStatus) OVER (PARTITION BY c.CheckID ORDER BY c.RunNo, c.ResultID) AS prev
    FROM CHECK_RESULT c
    WHERE c.ResultStatus IN ('PASS', 'FAIL')
)
SELECT q.CheckName                    AS `Check Name`,
       p.PipelineName                 AS `Pipeline Name`,
       SUM(s.ResultStatus = 'PASS')   AS `Times Passed`,
       SUM(s.ResultStatus = 'FAIL')   AS `Times Failed`,
       SUM(s.ResultStatus <> s.prev)  AS `Pass/Fail Switches`
FROM s
JOIN QUALITY_CHECK q USING (CheckID)
JOIN PIPELINE p USING (PipelineID)
GROUP BY s.CheckID, q.CheckName, p.PipelineName
HAVING `Times Passed` > 0 AND `Times Failed` > 0
ORDER BY `Pass/Fail Switches` DESC;
SELECT * FROM v_flaky_checks;

-- Q4. Which pipelines broke after working (regressions), and did they recover?
CREATE OR REPLACE VIEW v_regressions AS
WITH r AS (
    SELECT PipelineID, RunStatus,
           LAG(RunStatus) OVER (PARTITION BY PipelineID ORDER BY RunNo) AS prev
    FROM PIPELINE_RUN
)
SELECT p.PipelineName                                      AS `Pipeline Name`,
       SUM(r.RunStatus = 'FAILURE' AND r.prev = 'SUCCESS') AS `Times Broken`,
       SUM(r.RunStatus = 'SUCCESS' AND r.prev = 'FAILURE') AS `Times Recovered`
FROM r
JOIN PIPELINE p USING (PipelineID)
GROUP BY p.PipelineName
HAVING `Times Broken` > 0
ORDER BY `Times Broken` DESC;
SELECT * FROM v_regressions;

-- QUALITY

-- **Q5. Which kind of check catches the most problems?
CREATE OR REPLACE VIEW v_check_types AS
SELECT q.CheckType                                  AS `Check Type`,
       COUNT(*)                                     AS `Total Results`,
       SUM(c.ResultStatus = 'FAIL')                 AS `Failures`,
       ROUND(100 * AVG(c.ResultStatus = 'FAIL'), 1) AS `Failure Rate (%)`
FROM CHECK_RESULT c
JOIN QUALITY_CHECK q USING (CheckID)
GROUP BY q.CheckType
ORDER BY `Failure Rate (%)` DESC;
SELECT * FROM v_check_types;

-- **Q6. Which pipelines run with no quality checks at all?
CREATE OR REPLACE VIEW v_unchecked AS
SELECT p.PipelineName                                                          AS `Pipeline Name`,
       (SELECT COUNT(*) FROM PIPELINE_RUN r WHERE r.PipelineID = p.PipelineID) AS `Total Runs`
FROM PIPELINE p
WHERE NOT EXISTS (SELECT 1 FROM CHECK_RESULT c WHERE c.PipelineID = p.PipelineID)
ORDER BY `Total Runs` DESC;
SELECT * FROM v_unchecked;

-- **Q7. Do more complex pipelines (more steps) fail more often?
CREATE OR REPLACE VIEW v_complexity AS
SELECT p.PipelineName                                                           AS `Pipeline Name`,
       (SELECT COUNT(*) FROM PIPELINE_STEP s WHERE s.PipelineID = p.PipelineID) AS `Steps`,
       COUNT(r.RunNo)                                                           AS `Total Runs`,
       ROUND(100 * AVG(r.RunStatus = 'FAILURE'), 1)                             AS `Failure Rate (%)`
FROM PIPELINE p
LEFT JOIN PIPELINE_RUN r USING (PipelineID)
GROUP BY p.PipelineID, p.PipelineName
HAVING `Steps` > 10
ORDER BY `Steps` DESC ;
SELECT * FROM v_complexity;

-- INCIDENTS

-- **Q8. How long does each kind of incident take to fix?
CREATE OR REPLACE VIEW v_fix_time AS
SELECT IncidentType                              AS `Incident Type`,
       Severity                                  AS `Severity`,
       COUNT(*)                                  AS `Incidents`,
       ROUND(AVG(ResolutionTimeMinutes) / 60, 1) AS `Avg Fix Time (hours)`,
       ROUND(MAX(ResolutionTimeMinutes) / 60, 1) AS `Longest Fix Time (hours)`
FROM v_incident
GROUP BY IncidentType, Severity
ORDER BY `Avg Fix Time (hours)` DESC;
SELECT * FROM v_fix_time;

-- Q9. How many runs with a failed check turned into an incident?
CREATE OR REPLACE VIEW v_check_incidents AS
SELECT COUNT(DISTINCT c.PipelineID, c.RunNo) AS `Runs With a Failed Check`,
       COUNT(DISTINCT i.PipelineID, i.RunNo) AS `Runs That Opened an Incident`
FROM CHECK_RESULT c
LEFT JOIN INCIDENT i ON i.PipelineID = c.PipelineID AND i.RunNo = c.RunNo
WHERE c.ResultStatus = 'FAIL';
SELECT * FROM v_check_incidents;

-- COST AND IMPACT

-- *Q10a. Which checks use the most CI time?
CREATE OR REPLACE VIEW v_slow_checks AS
SELECT q.CheckName                      AS `Check Name`,
       p.PipelineName                   AS `Pipeline Name`,
       COUNT(*)                         AS `Times Run`,
       ROUND(AVG(c.ObservedValue))      AS `Avg Time (sec)`,
       ROUND(SUM(c.ObservedValue) / 60) AS `Total Time (min)`
FROM CHECK_RESULT c
JOIN QUALITY_CHECK q USING (CheckID)
JOIN PIPELINE p ON p.PipelineID = c.PipelineID
GROUP BY c.CheckID, q.CheckName, p.PipelineName
ORDER BY `Total Time (min)` DESC
LIMIT 10;
SELECT * FROM v_slow_checks;

-- Q10b. What share of all pipeline time is spent in checks?
CREATE OR REPLACE VIEW v_check_time AS
SELECT ROUND(SUM(ObservedValue) / 60)                                AS `Time in Checks (min)`,
       (SELECT ROUND(SUM(DurationSeconds) / 60) FROM v_pipeline_run) AS `Total Pipeline Time (min)`
FROM CHECK_RESULT;
SELECT * FROM v_check_time;

-- Q11. If a repo's source code breaks, which datasets and pipelines are affected?
CREATE OR REPLACE VIEW v_impact AS
WITH RECURSIVE down AS (
    SELECT DatasetID AS root, DatasetID AS ds FROM DATASET WHERE DatasetName = 'source'
    UNION
    SELECT down.root, dd.DownstreamDatasetID
    FROM down
    JOIN DATASET_DEPENDENCY dd ON dd.UpstreamDatasetID = down.ds
)
SELECT s.SourceName                 AS `Repository`,
       COUNT(DISTINCT down.ds) - 1  AS `Downstream Datasets`,
       COUNT(DISTINCT u.PipelineID) AS `Pipelines Affected`,
       GROUP_CONCAT(DISTINCT CASE WHEN down.ds <> down.root THEN d2.DatasetName END) AS `Affected Datasets`
FROM down
JOIN DATASET d       ON d.DatasetID = down.root
JOIN DATA_SOURCE s   ON s.SourceID = d.SourceID
JOIN DATASET d2      ON d2.DatasetID = down.ds
LEFT JOIN USES_DATA u ON u.DatasetID = down.ds
GROUP BY s.SourceName
ORDER BY `Downstream Datasets` DESC, `Pipelines Affected` DESC;
SELECT * FROM v_impact;

-- Q12. Which day of the week fails most? (UTC; small samples on some days)
CREATE OR REPLACE VIEW v_weekday AS
SELECT DAYNAME(StartTime)                         AS `Day`,
       COUNT(*)                                   AS `Total Runs`,
       ROUND(100 * AVG(RunStatus = 'FAILURE'), 1) AS `Failure Rate (%)`
FROM PIPELINE_RUN
GROUP BY DAYNAME(StartTime), WEEKDAY(StartTime)
ORDER BY WEEKDAY(StartTime);
SELECT * FROM v_weekday;
