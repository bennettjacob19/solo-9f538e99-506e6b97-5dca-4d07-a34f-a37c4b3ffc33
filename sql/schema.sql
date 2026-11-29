-- 部署日志及报表转存相关表结构
-- 所有“字节”口径统一为 UTF-8 编码后的真实字节数（octet_length）。

-- 1. 部署日志主表（维护对象：可追加 / 更正 / 删除）
CREATE TABLE IF NOT EXISTS deploy_log (
    seq         BIGSERIAL PRIMARY KEY,          -- 全局流水号，报表按它翻页
    source      TEXT NOT NULL,                  -- 来源（主机/服务/流水线）
    level       TEXT NOT NULL DEFAULT 'INFO',   -- 级别
    body        TEXT NOT NULL,                  -- 日志正文
    body_bytes  INTEGER NOT NULL GENERATED ALWAYS AS (octet_length(body)) STORED,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- 1.1 停用登记：按流水号区间（两端都含）屏蔽误采集的日志。
-- 只登记区间，绝不逐条改写 deploy_log；解除 = 打 released_at，不删历史。
CREATE TABLE IF NOT EXISTS log_deactivation (
    deactivation_id BIGSERIAL PRIMARY KEY,       -- 登记编号
    start_seq       BIGINT NOT NULL CHECK (start_seq >= 1),
    end_seq         BIGINT NOT NULL CHECK (end_seq >= start_seq),
    -- 生成的半开区间 [start, end+1)；查停用只用这个列，不扫日志行
    seq_range       INT8RANGE GENERATED ALWAYS AS
                    (int8range(start_seq, end_seq, '[]')) STORED,
    reason          TEXT,
    status          TEXT NOT NULL DEFAULT 'active'
                    CHECK (status IN ('active','released')),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    released_at     TIMESTAMPTZ
);
-- 覆盖查询（seq_range @> seq）与“下一个停用区起点”（lower）都走索引；
-- 只索引仍在生效的登记，解除后的登记不参与翻页判断。
CREATE INDEX IF NOT EXISTS idx_log_deactivation_range
    ON log_deactivation USING GIST (seq_range) WHERE status = 'active';
CREATE INDEX IF NOT EXISTS idx_log_deactivation_lower
    ON log_deactivation (lower(seq_range)) WHERE status = 'active';

-- 2. 报表登记：每份打开的长读事务对应一行
CREATE TABLE IF NOT EXISTS report (
    report_id       UUID PRIMARY KEY,
    opened_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    closed_at       TIMESTAMPTZ,
    status          TEXT NOT NULL DEFAULT 'open'
                    CHECK (status IN ('open','archived','abandoned')),
    -- 长事务的服务端进程号，供“独立连接确认事务已结束”核对
    reader_pid      INTEGER,
    snapshot_xmin   BIGINT,
    last_seq        BIGINT NOT NULL DEFAULT 0, -- 已交付给值班员/转存的最后流水号
    archived_dump_id UUID
);

-- 3. 数据库暂存区：转存先落这里（与成品分区物理隔离、可整批回滚）
CREATE TABLE IF NOT EXISTS dump_staging (
    id          BIGSERIAL PRIMARY KEY,
    report_id   UUID NOT NULL,
    seq         BIGINT NOT NULL,
    source      TEXT NOT NULL,
    level       TEXT NOT NULL,
    body        TEXT NOT NULL,
    body_bytes  INTEGER NOT NULL,
    staged_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (report_id, seq)
);
CREATE INDEX IF NOT EXISTS idx_dump_staging_report ON dump_staging(report_id);

-- 4. 成品区：报表归档（报表内一条日志一行，幂等）
CREATE TABLE IF NOT EXISTS report_archive (
    id          BIGSERIAL PRIMARY KEY,
    report_id   UUID NOT NULL,
    seq         BIGINT NOT NULL,
    source      TEXT NOT NULL,
    level       TEXT NOT NULL,
    body        TEXT NOT NULL,
    body_bytes  INTEGER NOT NULL,
    archived_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (report_id, seq)
);
CREATE INDEX IF NOT EXISTS idx_report_archive_report ON report_archive(report_id);

-- 5. 每次转存的台账（目标介质、字节预算、实际用量、清理结果）
CREATE TABLE IF NOT EXISTS dump_job (
    dump_id             UUID PRIMARY KEY,
    report_id           UUID NOT NULL REFERENCES report(report_id),
    target              TEXT NOT NULL CHECK (target IN ('database','local_volume')),
    db_staging_limit    INTEGER,
    local_volume_limit  INTEGER,
    rows_copied         INTEGER NOT NULL DEFAULT 0,
    new_bytes           BIGINT NOT NULL DEFAULT 0,
    staging_peak_bytes  BIGINT,
    local_peak_bytes    BIGINT,
    status              TEXT NOT NULL CHECK (status IN ('running','committed','failed','cleaned')),
    failure_reason      TEXT,
    local_path          TEXT,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at         TIMESTAMPTZ
);
