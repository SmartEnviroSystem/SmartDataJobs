package de.smartdata.jobs.data;

import java.nio.file.Path;
import java.time.OffsetDateTime;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Identity and bookkeeping of a single job run (replay-fields.md §3.2).
 *
 * One run corresponds to one row in the datajobs_log table. The runid is
 * minted by the runner (JobRunner), never by the database, so it can already
 * be referenced by child runs before the log row exists.
 *
 * Vocabulary of runstate:
 * scheduled|running|finished|failed|error|timeout|stopped|skipped|replayed|retried
 *
 * Vocabulary of errorclass:
 * network|http_4xx|http_5xx|timeout|exec|misconfigured|dependency|internal
 */
public class RunRecord {

    private final ChainRun chainRun;
    private final UUID runid;
    private final long jobid;
    private UUID parentrunid;
    private int step = 0;
    private String runstate;
    private String input;
    private String inputhash;
    private String errorclass;
    private int attempt = 1;
    private int retry;
    private int maxretries;
    private int retrydelaysecs;
    private UUID replayofrunid;
    private String replayreason;
    private OffsetDateTime resultvaliduntil;
    private long durationms = -1;
    private UUID inputfromrunid;
    private boolean relativePaths;
    private boolean isolatedTables;
    private Path stagingDir;
    private final AtomicBoolean closed = new AtomicBoolean();

    RunRecord(ChainRun chainRun, UUID runid, long jobid) {
        this.chainRun = chainRun;
        this.runid = runid;
        this.jobid = jobid;
    }

    public ChainRun getChainRun() {
        return chainRun;
    }

    public UUID getRunid() {
        return runid;
    }

    public long getJobid() {
        return jobid;
    }

    public UUID getChainrunid() {
        return chainRun.getChainrunid();
    }

    public Long getChainid() {
        return chainRun.getChainid();
    }

    public UUID getParentrunid() {
        return parentrunid;
    }

    public void setParentrunid(UUID parentrunid) {
        this.parentrunid = parentrunid;
    }

    public int getStep() {
        return step;
    }

    public void setStep(int step) {
        this.step = step;
    }

    public String getRunstate() {
        return runstate;
    }

    public void setRunstate(String runstate) {
        this.runstate = runstate;
    }

    public String getInput() {
        return input;
    }

    public void setInput(String input) {
        this.input = input;
    }

    public String getInputhash() {
        return inputhash;
    }

    public void setInputhash(String inputhash) {
        this.inputhash = inputhash;
    }

    public String getErrorclass() {
        return errorclass;
    }

    public void setErrorclass(String errorclass) {
        this.errorclass = errorclass;
    }

    public int getAttempt() {
        return attempt;
    }

    public void setAttempt(int attempt) {
        this.attempt = attempt;
    }

    /** Retries of the edge that started this run, 0 on the first attempt. */
    public int getRetry() {
        return retry;
    }

    public int getMaxretries() {
        return maxretries;
    }

    public int getRetrydelaysecs() {
        return retrydelaysecs;
    }

    public void setRetryPolicy(int maxretries, int retrydelaysecs) {
        this.maxretries = Math.max(0, maxretries);
        this.retrydelaysecs = Math.max(0, retrydelaysecs);
    }

    public boolean canRetry() {
        return retry < maxretries;
    }

    public UUID getReplayofrunid() {
        return replayofrunid;
    }

    public void setReplayofrunid(UUID replayofrunid) {
        this.replayofrunid = replayofrunid;
    }

    public String getReplayreason() {
        return replayreason;
    }

    public void setReplayreason(String replayreason) {
        this.replayreason = replayreason;
    }

    public OffsetDateTime getResultvaliduntil() {
        return resultvaliduntil;
    }

    public void setResultvaliduntil(OffsetDateTime resultvaliduntil) {
        this.resultvaliduntil = resultvaliduntil;
    }

    /**
     * Duration of the action execution in milliseconds. -1 = unknown/not
     * measured (the caller did not reach the action call).
     *
     * @return duration in ms or -1
     */
    public long getDurationms() {
        return durationms;
    }

    public void setDurationms(long durationms) {
        this.durationms = durationms;
    }

    public boolean isResultreused() {
        return inputfromrunid != null;
    }

    /** Identifies the predecessor run whose stored result supplied this input. */
    public UUID getInputfromrunid() {
        return inputfromrunid;
    }

    public void setInputfromrunid(UUID inputfromrunid) {
        this.inputfromrunid = inputfromrunid;
    }

    public boolean isRelativePaths() {
        return relativePaths;
    }

    public void setRelativePaths(boolean relativePaths) {
        this.relativePaths = relativePaths;
    }

    public boolean isIsolatedTables() {
        return isolatedTables;
    }

    public void setIsolatedTables(boolean isolatedTables) {
        this.isolatedTables = isolatedTables;
    }

    public Path getStagingDir() {
        return stagingDir;
    }

    public void setStagingDir(Path stagingDir) {
        this.stagingDir = stagingDir;
    }

    /**
     * Marks the run as done: it ended without running, or it ran and its
     * successors are opened. Only the first call counts.
     */
    public void close() {
        if (closed.compareAndSet(false, true)) {
            chainRun.closed();
        }
    }

    /** A new run with the same lineage and input. */
    public RunRecord nextRun() {
        RunRecord next = chainRun.add(UUID.randomUUID(), jobid);
        next.parentrunid = parentrunid;
        next.step = step;
        next.attempt = attempt;
        next.input = input;
        next.inputhash = inputhash;
        next.inputfromrunid = inputfromrunid;
        next.maxretries = maxretries;
        next.retrydelaysecs = retrydelaysecs;
        next.relativePaths = relativePaths;
        next.isolatedTables = isolatedTables;
        return next;
    }

    /** The next attempt after this run failed. */
    public RunRecord retryRun() {
        RunRecord next = nextRun();
        next.attempt = attempt + 1;
        next.retry = retry + 1;
        return next;
    }
}
