package de.smartdata.jobs.data;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * One execution of a chain (pipeline) and its job runs.
 *
 * chainrunid identifies this execution, chainid the chain definition
 * (datajobs_pipelines.id, null for a job run outside any pipeline).
 */
public class ChainRun {

    private final UUID chainrunid = UUID.randomUUID();
    private final Long chainid;
    private final List<RunRecord> runs = new CopyOnWriteArrayList<>();
    private final AtomicInteger open = new AtomicInteger();
    private volatile Runnable onDone;
    private volatile boolean stopped;
    private boolean stopRequested;

    public void stop() {
        stopped = true;
    }

    public boolean isStopped() {
        return stopped;
    }

    public void requestStop() {
        stopRequested = true;
    }

    public boolean hasReachedRequestedStop() {
        return stopRequested && isStopped();
    }

    public boolean stopBeforeJob(boolean stoppable) {
        if (stopRequested && stoppable) {
            stop();
        }
        return isStopped();
    }

    public ChainRun(Long chainid) {
        this.chainid = chainid;
    }

    public UUID getChainrunid() {
        return chainrunid;
    }

    public Long getChainid() {
        return chainid;
    }

    public List<RunRecord> getRuns() {
        return runs;
    }

    /** Opens the first run of the job; its runid is the chainrunid. */
    public RunRecord newRootRun(long jobid) {
        return add(chainrunid, jobid);
    }

    /** Opens a run of the job triggered by parent. */
    public RunRecord newRun(RunRecord parent, long jobid) {
        RunRecord run = add(UUID.randomUUID(), jobid);
        run.setParentrunid(parent.getRunid());
        run.setStep(parent.getStep() + 1);
        return run;
    }

    /** Runs once when the last open run of this chain run is closed. */
    public void onDone(Runnable onDone) {
        this.onDone = onDone;
    }

    RunRecord add(UUID runid, long jobid) {
        RunRecord run = new RunRecord(this, runid, jobid);
        open.incrementAndGet();
        runs.add(run);
        return run;
    }

    void closed() {
        Runnable done = onDone;
        if (open.decrementAndGet() == 0 && done != null) {
            done.run();
        }
    }
}
