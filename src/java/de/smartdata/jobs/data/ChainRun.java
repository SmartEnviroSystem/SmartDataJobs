package de.smartdata.jobs.data;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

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

    /** Opens the first run; its runid is the chainrunid. */
    public RunRecord newRootRun() {
        return add(chainrunid);
    }

    /** Opens a run triggered by parent. */
    public RunRecord newRun(RunRecord parent) {
        RunRecord run = add(UUID.randomUUID());
        run.setParentrunid(parent.getRunid());
        run.setStep(parent.getStep() + 1);
        return run;
    }

    RunRecord add(UUID runid) {
        RunRecord run = new RunRecord(this, runid);
        runs.add(run);
        return run;
    }
}
