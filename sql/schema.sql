
SET NAMES utf8mb4;
DROP DATABASE IF EXISTS pipelinepulse;
CREATE DATABASE pipelinepulse CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;
USE pipelinepulse;

CREATE TABLE PIPELINE (
    PipelineID    BIGINT        NOT NULL,   -- GitHub workflow id
    PipelineName  VARCHAR(200)  NOT NULL,
    Status        VARCHAR(30)   NOT NULL,
    Description   VARCHAR(500),
    CONSTRAINT pk_pipeline PRIMARY KEY (PipelineID),
    CONSTRAINT uq_pipeline_name UNIQUE (PipelineName),
    CONSTRAINT ck_pipeline_status CHECK (Status IN
        ('ACTIVE', 'DISABLED_MANUALLY', 'DISABLED_INACTIVITY', 'DISABLED_FORK', 'DELETED'))
);

CREATE TABLE PIPELINE_STEP (
    StepID       INT           NOT NULL,
    StepName     VARCHAR(255)  NOT NULL,
    StepType     VARCHAR(20)   NOT NULL,
    StepOrder    INT           NOT NULL,
    Description  VARCHAR(500),
    PipelineID   BIGINT        NOT NULL,    -- CONTAINS (1:N)
    CONSTRAINT pk_pipeline_step PRIMARY KEY (StepID),
    CONSTRAINT uq_step_order UNIQUE (PipelineID, StepOrder),
    CONSTRAINT fk_step_pipeline FOREIGN KEY (PipelineID)
        REFERENCES PIPELINE (PipelineID) ON DELETE CASCADE,
    CONSTRAINT ck_step_type CHECK (StepType IN ('EXTRACT', 'TRANSFORM', 'VALIDATE', 'LOAD')),
    CONSTRAINT ck_step_order CHECK (StepOrder > 0)
);

-- Weak entity: identified by its pipeline plus the partial key RunNo.
CREATE TABLE PIPELINE_RUN (
    RunNo          INT          NOT NULL,
    PipelineID     BIGINT       NOT NULL,
    StartTime      DATETIME     NOT NULL,
    EndTime        DATETIME,                -- NULL while the run is active
    RunStatus      VARCHAR(20)  NOT NULL,
    RowsProcessed  BIGINT,
    -- Key order (PipelineID, RunNo) must match the FKs in CHECK_RESULT and INCIDENT.
    CONSTRAINT pk_pipeline_run PRIMARY KEY (PipelineID, RunNo),
    CONSTRAINT fk_run_pipeline FOREIGN KEY (PipelineID)
        REFERENCES PIPELINE (PipelineID) ON DELETE CASCADE,
    CONSTRAINT ck_run_status CHECK (RunStatus IN
        ('QUEUED', 'PENDING', 'WAITING', 'REQUESTED', 'IN_PROGRESS', 'SUCCESS', 'FAILURE',
         'CANCELLED', 'SKIPPED', 'TIMED_OUT', 'STARTUP_FAILURE', 'ACTION_REQUIRED',
         'NEUTRAL', 'STALE')),
    CONSTRAINT ck_run_times CHECK (EndTime >= StartTime),
    CONSTRAINT ck_run_rows CHECK (RowsProcessed >= 0)
);

CREATE TABLE DATA_SOURCE (
    SourceID        INT           NOT NULL,
    SourceName      VARCHAR(100)  NOT NULL,
    SourceType      VARCHAR(30)   NOT NULL,
    SourceLocation  VARCHAR(500)  NOT NULL,
    SourceStatus    VARCHAR(20)   NOT NULL,
    CONSTRAINT pk_data_source PRIMARY KEY (SourceID),
    CONSTRAINT ck_source_type CHECK (SourceType IN
        ('GIT_REPOSITORY', 'REST_API', 'DATABASE', 'FILE_FEED', 'STREAM')),
    CONSTRAINT ck_source_status CHECK (SourceStatus IN
        ('ACTIVE', 'DEGRADED', 'UNREACHABLE', 'ARCHIVED'))
);

CREATE TABLE DATASET (
    DatasetID        INT           NOT NULL,
    DatasetName      VARCHAR(200)  NOT NULL,
    DataFormat       VARCHAR(30)   NOT NULL,
    StorageLocation  VARCHAR(500)  NOT NULL,
    SourceID         INT           NOT NULL,   -- PROVIDES (1:N)
    CONSTRAINT pk_dataset PRIMARY KEY (DatasetID),
    CONSTRAINT uq_dataset_name UNIQUE (SourceID, DatasetName),   -- every repo has a 'source'
    CONSTRAINT fk_dataset_source FOREIGN KEY (SourceID) REFERENCES DATA_SOURCE (SourceID)
);

CREATE TABLE USES_DATA (
    PipelineID  BIGINT       NOT NULL,
    DatasetID   INT          NOT NULL,
    DataRole    VARCHAR(10)  NOT NULL,
    CONSTRAINT pk_uses_data PRIMARY KEY (PipelineID, DatasetID),
    CONSTRAINT fk_uses_pipeline FOREIGN KEY (PipelineID)
        REFERENCES PIPELINE (PipelineID) ON DELETE CASCADE,
    CONSTRAINT fk_uses_dataset FOREIGN KEY (DatasetID)
        REFERENCES DATASET (DatasetID) ON DELETE CASCADE,
    CONSTRAINT ck_data_role CHECK (DataRole IN ('INPUT', 'OUTPUT'))
);

CREATE TABLE DATASET_DEPENDENCY (
    UpstreamDatasetID    INT  NOT NULL,
    DownstreamDatasetID  INT  NOT NULL,
    CONSTRAINT pk_dataset_dependency PRIMARY KEY (UpstreamDatasetID, DownstreamDatasetID),
    CONSTRAINT fk_dep_upstream FOREIGN KEY (UpstreamDatasetID) REFERENCES DATASET (DatasetID),
    CONSTRAINT fk_dep_downstream FOREIGN KEY (DownstreamDatasetID) REFERENCES DATASET (DatasetID),
    CONSTRAINT ck_dep_not_self CHECK (UpstreamDatasetID <> DownstreamDatasetID)
);

CREATE TABLE QUALITY_CHECK (
    CheckID      INT           NOT NULL,
    CheckName    VARCHAR(255)  NOT NULL,
    CheckType    VARCHAR(20)   NOT NULL,
    Severity     VARCHAR(10)   NOT NULL,
    Description  VARCHAR(500),
    DatasetID    INT           NOT NULL,     -- HAS_CHECK (1:N)
    CONSTRAINT pk_quality_check PRIMARY KEY (CheckID),
    CONSTRAINT fk_check_dataset FOREIGN KEY (DatasetID)
        REFERENCES DATASET (DatasetID) ON DELETE CASCADE,
    CONSTRAINT ck_check_type CHECK (CheckType IN
        ('COMPLETENESS', 'VALIDITY', 'SECURITY', 'TEST', 'STATIC_ANALYSIS')),
    CONSTRAINT ck_check_severity CHECK (Severity IN ('LOW', 'MEDIUM', 'HIGH', 'CRITICAL'))
);

CREATE TABLE CHECK_RESULT (
    ResultID       INT            NOT NULL,
    ResultStatus   VARCHAR(10)    NOT NULL,
    FailedRows     INT,
    ObservedValue  DECIMAL(18,4),
    CheckedAt      DATETIME       NOT NULL,
    CheckID        INT            NOT NULL,  -- PRODUCES (1:N)
    PipelineID     BIGINT         NOT NULL,  -- HAS_RESULT (1:N)
    RunNo          INT            NOT NULL,
    CONSTRAINT pk_check_result PRIMARY KEY (ResultID),
    CONSTRAINT fk_result_check FOREIGN KEY (CheckID)
        REFERENCES QUALITY_CHECK (CheckID) ON DELETE CASCADE,
    CONSTRAINT fk_result_run FOREIGN KEY (PipelineID, RunNo)
        REFERENCES PIPELINE_RUN (PipelineID, RunNo) ON DELETE CASCADE,
    CONSTRAINT ck_result_status CHECK (ResultStatus IN
        ('PASS', 'FAIL', 'SKIPPED', 'CANCELLED', 'ERROR')),
    CONSTRAINT ck_result_failed_rows CHECK (FailedRows >= 0)
);

CREATE TABLE INCIDENT (
    IncidentID    INT           NOT NULL,
    IncidentType  VARCHAR(30)   NOT NULL,
    Severity      VARCHAR(10)   NOT NULL,
    Status        VARCHAR(15)   NOT NULL,
    OpenedAt      DATETIME      NOT NULL,
    ResolvedAt    DATETIME,                  -- NULL while open
    Description   VARCHAR(500),
    PipelineID    BIGINT        NOT NULL,    -- GENERATES (1:N)
    RunNo         INT           NOT NULL,
    CONSTRAINT pk_incident PRIMARY KEY (IncidentID),
    CONSTRAINT fk_incident_run FOREIGN KEY (PipelineID, RunNo)
        REFERENCES PIPELINE_RUN (PipelineID, RunNo) ON DELETE CASCADE,
    CONSTRAINT ck_incident_type CHECK (IncidentType IN
        ('DATA_QUALITY', 'EXECUTION_FAILURE', 'DEPLOYMENT_FAILURE',
         'CONFIGURATION_ERROR', 'TIMEOUT')),
    CONSTRAINT ck_incident_severity CHECK (Severity IN ('LOW', 'MEDIUM', 'HIGH', 'CRITICAL')),
    CONSTRAINT ck_incident_status CHECK (Status IN ('OPEN', 'INVESTIGATING', 'RESOLVED')),
    CONSTRAINT ck_incident_times CHECK (ResolvedAt >= OpenedAt),
    CONSTRAINT ck_incident_resolved CHECK ((Status = 'RESOLVED') = (ResolvedAt IS NOT NULL))
);

CREATE VIEW v_pipeline_run AS
SELECT r.*, TIMESTAMPDIFF(SECOND, r.StartTime, r.EndTime) AS DurationSeconds
FROM PIPELINE_RUN r;

CREATE VIEW v_incident AS
SELECT i.*, TIMESTAMPDIFF(MINUTE, i.OpenedAt, i.ResolvedAt) AS ResolutionTimeMinutes
FROM INCIDENT i;
