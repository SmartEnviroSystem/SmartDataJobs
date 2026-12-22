package de.smartdata.jobs.data;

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
 * scheduled|running|finished|failed|error|timeout|stopped|skipped|replayed
 *
 * Vocabulary of errorclass:
 * network|http_4xx|http_5xx|timeout|exec|misconfigured|dependency|internal
 */
public class RunRecord {

    /** Keep the source order local to this path, even when a pipeline branches. */
    public record MatchingSources(String sourceA, String sourceB) {}
    private MatchingSources matchingSources;

    public MatchingSources getMatchingSources() {
        return matchingSources;
    }

    public void setMatchingSources(MatchingSources sources) {
        this.matchingSources = sources;
    }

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
    private UUID replayofrunid;
    private String replayreason;
    private OffsetDateTime resultvaliduntil;
    private long durationms = -1;
    private UUID inputfromrunid;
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
        return next;
    }
}
