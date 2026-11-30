-- ops schema in wwi_dw for the ingestion job.
-- Idempotent: the job runs it at every start. Batches are separated by GO lines.

IF SCHEMA_ID(N'ops') IS NULL
    EXEC (N'CREATE SCHEMA ops');
GO

IF OBJECT_ID(N'ops.ingest_run', N'U') IS NULL
    CREATE TABLE ops.ingest_run (
        run_id         varchar(40)    NOT NULL,
        clock          datetime2(7)   NOT NULL,  -- simulated "now": exclusive upper bound of every window in the run
        status         varchar(16)    NOT NULL,
        started_at     datetime2(3)   NOT NULL,  -- real time, UTC
        completed_at   datetime2(3)   NULL,
        rows_total     bigint         NULL,
        manifest_path  nvarchar(400)  NULL,
        image_tag      nvarchar(100)  NULL,
        error_message  nvarchar(4000) NULL,
        CONSTRAINT pk_ingest_run PRIMARY KEY (run_id),
        CONSTRAINT ck_ingest_run_status CHECK (status IN ('running', 'succeeded', 'failed'))
    );
GO

IF OBJECT_ID(N'ops.ingest_run_table', N'U') IS NULL
    CREATE TABLE ops.ingest_run_table (
        run_id        varchar(40)   NOT NULL,
        table_name    sysname       NOT NULL,
        window_start  datetime2(7)  NULL,      -- inclusive; NULL = from the beginning
        window_end    datetime2(7)  NOT NULL,  -- exclusive
        row_count     bigint        NOT NULL,
        file_count    int           NOT NULL,
        folder_path   nvarchar(400) NOT NULL,
        CONSTRAINT pk_ingest_run_table PRIMARY KEY (run_id, table_name),
        CONSTRAINT fk_ingest_run_table_run FOREIGN KEY (run_id) REFERENCES ops.ingest_run (run_id)
    );
GO

IF OBJECT_ID(N'ops.ingest_watermark', N'U') IS NULL
    CREATE TABLE ops.ingest_watermark (
        table_name        sysname       NOT NULL,
        watermark_column  sysname       NOT NULL,
        high_watermark    datetime2(7)  NOT NULL,  -- exclusive upper bound of the last committed window
        last_run_id       varchar(40)   NOT NULL,
        updated_at        datetime2(3)  NOT NULL,
        CONSTRAINT pk_ingest_watermark PRIMARY KEY (table_name)
    );
GO
