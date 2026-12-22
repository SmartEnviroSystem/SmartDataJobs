package de.smartdata.jobs.data;

import java.util.List;
import java.util.Locale;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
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
    private final String pipelineName;
    private final List<RunRecord> runs = new CopyOnWriteArrayList<>();
    // Shared across steps even when an edge suppresses the input payload.
    private final Set<Table> sources = ConcurrentHashMap.newKeySet();

    private final AtomicInteger open = new AtomicInteger();
    private volatile Runnable onDone;
    private volatile boolean stopped;
    private boolean stopRequested;

    private record Table(String storage, String collection) {
        Table {
            storage = normalize(storage);
            collection = normalize(collection);
        }

        private static String normalize(String name) {
            return name.strip().replace("\"", "").toLowerCase(Locale.ROOT);
        }
    }

    public void registerSource(String storage, String collection) {
        sources.add(new Table(storage, collection));
    }

    public boolean isSource(String storage, String collection) {
        return sources.contains(new Table(storage, collection));
    }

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
        this(chainid, null);
    }

    public ChainRun(Long chainid, String pipelineName) {
        this.chainid = chainid;
        this.pipelineName = pipelineName;
    }

    public String resultCollection() {
        String name = pipelineName == null ? "" : pipelineName.toLowerCase(Locale.ROOT)
                .replaceAll("[^a-z0-9]+", "_").replaceAll("^_|_$", "");
        if (name.isEmpty()) {
            name = "pipeline_" + chainid;
        } else if (Character.isDigit(name.charAt(0))) {
            name = "p_" + name;
        }
        // PostgreSQL identifiers allow 63 bytes. Keep all 32 hexadecimal UUID digits.
        return name.substring(0, Math.min(30, name.length())) + "_" + chainrunid.toString().replace("-", "");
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
        run.setMatchingSources(parent.getMatchingSources());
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
