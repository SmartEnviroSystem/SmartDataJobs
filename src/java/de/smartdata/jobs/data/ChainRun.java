package de.smartdata.jobs.data;

import java.io.IOException;
import java.nio.file.DirectoryNotEmptyException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Comparator;
import java.util.List;
import java.util.Locale;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

/**
 * One execution of a chain (pipeline) and its job runs.
 *
 * chainrunid identifies this execution, chainid the chain definition
 * (datajobs_pipelines.id, null for a job run outside any pipeline).
 */
public class ChainRun {

    private final UUID chainrunid = UUID.randomUUID();
    private final Long chainid;
    private final String outputFolder;
    private final List<RunRecord> runs = new CopyOnWriteArrayList<>();
    private final List<Path> committedStageDirs = new CopyOnWriteArrayList<>();
    private final AtomicInteger open = new AtomicInteger();
    private volatile Runnable onDone;
    private volatile boolean stopped;
    private volatile boolean failed;
    private boolean stopRequested;

    public void stop() {
        stopped = true;
    }

    public boolean isStopped() {
        return stopped;
    }

    public void markFailed() {
        failed = true;
    }

    public boolean isFailed() {
        return failed;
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

    public ChainRun(Long chainid, String outputFolder) {
        this.chainid = chainid;
        this.outputFolder = outputFolder != null && !outputFolder.isBlank() ? outputFolder.trim() : null;
    }

    public UUID getChainrunid() {
        return chainrunid;
    }

    public Long getChainid() {
        return chainid;
    }

    public String getOutputFolder() {
        return outputFolder;
    }

    public List<RunRecord> getRuns() {
        return runs;
    }

    /**
     * Derives an isolated PostgreSQL collection name in {@code name_hex} format
     * (capped to PostgreSQL's 63-byte identifier limit, keeping all 32 UUID hex digits).
     */
    public static String isolatedCollection(String baseName, UUID id) {
        String name = baseName == null ? "" : baseName.strip().toLowerCase(Locale.ROOT)
                .replaceAll("[^a-z0-9_]+", "_").replaceAll("^_+|_+$", "");
        if (name.isEmpty()) {
            name = "isolated";
        } else if (Character.isDigit(name.charAt(0))) {
            name = "t_" + name;
        }
        String hex = id.toString().replace("-", "");
        return name.substring(0, Math.min(30, name.length())) + "_" + hex;
    }

    public String isolatedCollection(String baseName) {
        return isolatedCollection(baseName, chainrunid);
    }

    /** Creates and returns a dedicated staging directory for one job stage inside this chain run. */
    public Path prepareStageDir(RunRecord run) throws IOException {
        if (outputFolder == null) {
            throw new IllegalStateException("Job has relativepaths=true, but no pipeline outputfolder is configured.");
        }
        Path dir = stagingRoot().resolve(run.getRunid().toString());
        Files.createDirectories(dir);
        return dir;
    }

    /** Records a stage directory whose job succeeded, to be moved into outputFolder when the pipeline succeeds. */
    public void recordCommittedStageDir(Path dir) {
        if (dir != null) {
            committedStageDirs.add(dir);
        }
    }

    /** Moves all staged files from committed stages into outputFolder (overwriting existing files) and cleans up staging. */
    public void commitStagedFiles() throws IOException {
        if (outputFolder == null || committedStageDirs.isEmpty()) {
            cleanupStaging();
            return;
        }
        Path targetRoot = Path.of(outputFolder).toAbsolutePath().normalize();
        Files.createDirectories(targetRoot);
        try {
            for (Path stageDir : committedStageDirs) {
                if (!Files.isDirectory(stageDir)) {
                    continue;
                }
                try (Stream<Path> walk = Files.walk(stageDir)) {
                    List<Path> files = walk.filter(Files::isRegularFile).toList();
                    for (Path source : files) {
                        Path rel = stageDir.relativize(source);
                        Path target = targetRoot.resolve(rel).normalize();
                        if (!target.startsWith(targetRoot)) {
                            throw new IOException("Staged path escapes outputfolder: " + rel);
                        }
                        if (target.getParent() != null) {
                            Files.createDirectories(target.getParent());
                        }
                        Files.move(source, target, StandardCopyOption.REPLACE_EXISTING);
                    }
                }
            }
        } finally {
            cleanupStaging();
        }
    }

    /** Removes this chain run's staging directory (and the parent .staging folder if empty). */
    public void cleanupStaging() {
        if (outputFolder == null) {
            return;
        }
        Path runStaging = stagingRoot();
        deleteRecursively(runStaging);
        Path stagingParent = runStaging.getParent();
        if (stagingParent != null) {
            try {
                Files.deleteIfExists(stagingParent);
            } catch (DirectoryNotEmptyException ignored) {
                // Another active chain run still uses .staging
            } catch (IOException ignored) {
            }
        }
    }

    private Path stagingRoot() {
        return Path.of(outputFolder).toAbsolutePath().normalize()
                .resolve(".staging")
                .resolve(chainrunid.toString());
    }

    /** Best-effort recursive deletion of a staging directory. */
    public static void deleteRecursively(Path dir) {
        if (dir == null || !Files.exists(dir)) {
            return;
        }
        try (Stream<Path> walk = Files.walk(dir)) {
            walk.sorted(Comparator.reverseOrder()).forEach(p -> {
                try {
                    Files.deleteIfExists(p);
                } catch (IOException ignored) {
                }
            });
        } catch (IOException ignored) {
        }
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
