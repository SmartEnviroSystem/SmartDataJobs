package de.smartdata.jobs.threads;

import de.smartdata.jobs.actions.*;
import de.smartdata.jobs.data.ChainRun;
import de.smartdata.jobs.data.JobTransaction;
import de.smartdata.jobs.data.SmartDataAccessor;
import de.smartdata.jobs.data.SmartDataAccessorException;
import de.smartdata.jobs.data.RunRecord;
import de.fhbielefeld.scl.rest.util.JSONFormatter;
import de.ngi.logging.Logger;
import de.ngi.restutils.DateTimeParser;
import jakarta.json.Json;
import jakarta.json.JsonArray;
import jakarta.json.JsonArrayBuilder;
import jakarta.json.JsonException;
import jakarta.json.JsonNumber;
import jakarta.json.JsonObject;
import jakarta.json.JsonObjectBuilder;
import jakarta.json.JsonString;
import jakarta.json.JsonReader;
import jakarta.json.JsonValue;
import java.io.IOException;
import java.io.StringReader;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Map.Entry;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * Manages and runs jobs.
 *
 * Every execution creates a {@link RunRecord} that carries the run identity,
 * lineage and input snapshot written to datajobs_log alongside the classic
 * result columns (replay-fields.md §3.2):
 *
 * - runid: uuid minted by this runner (never by the database), so the id is
 *   known before the log row exists and child runs can reference it.
 * - chainrunid: the logical chain traversal. A root execution (schedule tick
 *   or manual start) opens its own chain run: chainrunid = runid. Successor
 *   jobs inherit the chainrunid of their parent run (see {@link ChainRun}).
 * - chainid: the chain definition the chain run follows; a successor only
 *   takes edges of this chain. null = the job runs outside any chain.
 * - parentrunid: the run that triggered this one (null for root runs).
 * - step: position in the chain run (root = 0, successors = parent step + 1).
 *
 * The derived booleans iserror/wastimeout keep their meaning; runstate holds
 * the normalised state and errorclass the coarse failure taxonomy.
 *
 * @author Florian Fehring
 */
public class JobRunner {

    // CHANGED from ManagedScheduledExecutorService to ScheduledExecutorService
    private ScheduledExecutorService executorService;
    private ScheduledExecutorService priorityExecutor;

    // Registration, admission and cancellation share the lock with pipeline handover.
    private final Map<JobKey, JobSchedules> jobSchedules = new HashMap<>();
    private final Map<JobKey, Schedule> pipelineTimers = new HashMap<>();

    private record JobKey(String url, String collection, String storage, Long id) {
        String displayCode() {
            return url + collection + storage + id;
        }
    }

    private enum JobMode { TIMED, ONCE, PIPELINE }

    /** Failures a retry cannot fix. */
    private static final Set<String> NOT_RETRYABLE = Set.of("misconfigured", "http_4xx");

    private static class JobSchedules {
        final List<Schedule> entries = new ArrayList<>();
        // Timer ticks and independent runs of this job may become due together.
        final Object executionLock = new Object();
    }

    /**
     * A pipeline run that executes or waits. A run waits at its start until
     * no earlier run shares a job with it, never in the middle of the run.
     */
    private record PipelineRun(String smartdataurl, String collection, String storage, long chainid, long startjob, Set<Long> jobs, ChainRun chainRun) {

        boolean inScope(String url, String jobsCollection, String jobsStorage) {
            return smartdataurl.equals(url) && collection.equals(jobsCollection) && storage.equals(jobsStorage);
        }

        boolean conflicts(PipelineRun other) {
            return inScope(other.smartdataurl, other.collection, other.storage)
                    && (chainid == other.chainid || !Collections.disjoint(jobs, other.jobs));
        }
    }

    // Both guarded by pipelineLock, in start order.
    private final Object pipelineLock = new Object();
    private final List<PipelineRun> activePipelineRuns = new ArrayList<>();
    private final List<PipelineRun> waitingPipelineRuns = new ArrayList<>();

    /** A scheduled job and whether it is executing or stopped. */
    private static class Schedule {
        final JobMode mode;
        final boolean repeating;
        Future<?> future;
        volatile boolean running;
        volatile boolean stopped;
        volatile RunRecord current;
        boolean actionFinished;

        Schedule(JobMode mode, boolean repeating) {
            this.mode = mode;
            this.repeating = repeating;
        }

        synchronized boolean begin() {
            running = !stopped;
            return running;
        }

        /** @return false if already stopped or done */
        synchronized boolean stop(boolean interrupt) {
            if (stopped || future.isDone()) {
                return false;
            }
            stopped = true;
            future.cancel(interrupt);
            return true;
        }
    }

    // Singleton instance
    private static volatile JobRunner instance;

    // Private constructor
    private JobRunner() {
        // Empty - initialization happens in JobRunnerInitializer
    }

    // getInstance method
    public static JobRunner getInstance() {
        if (instance == null) {
            synchronized (JobRunner.class) {
                if (instance == null) {
                    instance = new JobRunner();
                }
            }
        }
        return instance;
    }

    /**
     * Set the executor service (called by JobRunnerInitializer)
     *
     * @param executorService the executor service to use
     */
    public void setExecutorService(ScheduledExecutorService executorService) {
        this.executorService = executorService;
    }

    /**
     * Set the priority executor (called by JobRunnerInitializer)
     *
     * @param priorityExecutor the priority executor to use
     */
    public void setPriorityExecutor(ScheduledExecutorService priorityExecutor) {
        this.priorityExecutor = priorityExecutor;
    }

    /**
     * Start all defined jobs
     *
     * @param smartdataurl URL to the SmartData Instance that contains job
     * informations
     * @param collection Name of the collection contianing job informations
     * @param storage Storage containing job informations
     * @return JsonArray with information for every job
     * @throws JobRunnerException
     */
    public synchronized JsonArray startAll(String smartdataurl, String collection, String storage) throws JobRunnerException {
        SmartDataAccessor acc = new SmartDataAccessor(smartdataurl);
        try {
            Set<Long> pipelineStarts = this.assignChainIds(acc, storage, collection);
            // Jobs array from database
            JsonObjectBuilder result = Json.createObjectBuilder();
            JsonArray jobs = acc.fetchData(storage, collection, null, null, null, null, null, null, null, result);
            // Jobs array for output (because fetched one is not modifyable)
            JsonArrayBuilder jobinfos = Json.createArrayBuilder();
            for (JsonObject job : jobs.getValuesAs(JsonObject.class)) {
                // A pipeline timer owns execution of its start job.
                if (!job.getBoolean("active", false) || pipelineStarts.contains(job.getJsonNumber("id").longValue())) {
                    continue;
                }

                JsonObject jobinfo = this.executeJob(smartdataurl, collection, storage, job, acc, null, null, JobMode.TIMED);
                if (jobinfo.containsKey("result")) {
                    this.startJobChain(smartdataurl, collection, storage, jobinfo);
                }
                jobinfos.add(jobinfo);
            }
            this.schedulePipelines(smartdataurl, collection, storage, acc);
            return jobinfos.build();
        } catch (SmartDataAccessorException ex) {
            JobRunnerException jrex = new JobRunnerException(ex.getLocalizedMessage());
            jrex.initCause(ex);
            throw jrex;
        }
    }

    /**
     * Starts one single job. Used for manually started jobs and for
     * successor jobs of a chain.
     *
     * @param smartdataurl URL to the SmartData Instance that contains job
     * informations
     * @param collection Name of the collection contianing job informations
     * @param storage Storage containing job informations
     * @param jobid Jobs id
     * @param preJobInfo Result of the previous job (if started over a chain)
     * @return Job execution result
     * @throws JobRunnerException
     */
    public JsonArray start(String smartdataurl, String collection, String storage, Long jobid, JsonObject preJobInfo) throws JobRunnerException {
        return this.start(smartdataurl, collection, storage, jobid, preJobInfo, null);
    }

    /** Runs the job once now, whether it is active or not; start, stop and repeatsecs are ignored. */
    public JsonObject startOnce(String smartdataurl, String collection, String storage, long jobid) throws JobRunnerException {
        SmartDataAccessor acc = new SmartDataAccessor(smartdataurl);
        try {
            JsonArray jobs = acc.fetchData(storage, collection, null, "id,eq," + jobid, null, null, null, null, null, Json.createObjectBuilder());
            if (jobs.isEmpty()) {
                throw new NoSuchElementException("There is no job >" + jobid + "<.");
            }
            RunRecord run = new ChainRun(null).newRootRun(jobid);
            JsonObject result = this.executeJob(smartdataurl, collection, storage, jobs.getJsonObject(0), acc, null, run, JobMode.ONCE);
            if (result.containsKey("executionmode")) {
                return Json.createObjectBuilder().add("id", jobid).add("runid", run.getRunid().toString())
                        .add("executionmode", "once").build();
            }
            if (!result.containsKey("error") && "misconfigured".equals(run.getErrorclass())) {
                throw new IllegalArgumentException(result.getString("statemsg"));
            }
            throw new JobRunnerException(result.getString("error", "Could not schedule job >" + jobid + "<."));
        } catch (SmartDataAccessorException | RejectedExecutionException ex) {
            JobRunnerException jrex = new JobRunnerException(ex.getLocalizedMessage());
            jrex.initCause(ex);
            throw jrex;
        }
    }

    /**
     * Starts one single job with explicit run bookkeeping. When the run
     * record is null (manual start / schedule tick) a new root run is opened:
     * a fresh runid that is also the chainrunid, step 0, no parent.
     */
    private JsonArray start(String smartdataurl, String collection, String storage, Long jobid, JsonObject preJobInfo, RunRecord run) throws JobRunnerException {
        Logger.log("->start()");
        SmartDataAccessor acc = new SmartDataAccessor(smartdataurl);
        try {
            // Jobs array from database
            JsonObjectBuilder result = Json.createObjectBuilder();
            JsonArray jobs = acc.fetchData(storage, collection, null, "id,eq," + jobid, null, null, null, null, null, result);
            if (jobs.isEmpty() && run != null) {
                run.close();
            }
            // Jobs array for output (because fetched one is not modifyable)
            JsonArrayBuilder jobinfos = Json.createArrayBuilder();
            for (JsonObject job : jobs.getValuesAs(JsonObject.class)) {
                JsonObject jobinfo = this.executeJob(smartdataurl, collection, storage, job, acc, preJobInfo, run,
                        run != null && run.getChainid() != null ? JobMode.PIPELINE : JobMode.TIMED);
                JsonObjectBuilder jobinfo2 = Json.createObjectBuilder();
                jobinfo.forEach(jobinfo2::add);
                if (jobinfo.containsKey("result")) {
                    jobinfo2.add("chainedJobs", this.startJobChain(smartdataurl, collection, storage, jobinfo));
                }
                jobinfos.add(jobinfo2.build());
            }
            return jobinfos.build();
        } catch (SmartDataAccessorException ex) {
            if (run != null) {
                run.close();
            }
            JobRunnerException jrex = new JobRunnerException(ex.getLocalizedMessage());
            jrex.initCause(ex);
            throw jrex;
        }
    }

    /**
     * Exeutes a single job
     *
     * @param smartdataurl URL to the SmartData Instance that contains job
     * informations
     * @param collection Name of the collection contianing job informations
     * @param storage Storage containing job informations
     * @param job Job information object
     * @param acc SmartDataAccessor
     * @param preJobInfo Result of the previous job (chains)
     * @param run Run bookkeeping; when null a new root run is opened
     * @return JsonObject with job info and execution results
     */
    private JsonObject executeJob(String smartdataurl, String collection, String storage, JsonObject job, SmartDataAccessor acc, JsonObject preJobInfo, RunRecord run, JobMode mode) {
        // Open run record when not called from a chain
        final RunRecord runRecord = run != null ? run : new ChainRun(null).newRootRun(job.getJsonNumber("id").longValue());
        JsonObject result = null;
        try {
            result = this.scheduleJob(smartdataurl, collection, storage, job, acc, preJobInfo, runRecord, mode);
            return result;
        } finally {
            // A scheduled run closes itself once it is done.
            if (result == null || !result.containsKey("executionmode")) {
                runRecord.close();
            }
        }
    }

    private JsonObject scheduleJob(String smartdataurl, String collection, String storage, JsonObject job, SmartDataAccessor acc, JsonObject preJobInfo, RunRecord runRecord, JobMode mode) {
        Logger.log("executeJob(" + job.getInt("id") + ")");

        // Create Json for returning info about executed (onc time execution) or sheduled (recurring execution) job
        JsonObjectBuilder returnJson = Json.createObjectBuilder(job);
        Long jobid = job.getJsonNumber("id").longValue();

        try {
            if (mode != JobMode.ONCE && !job.getBoolean("active", false)) {
                returnJson.add("state", "skipped");
                returnJson.add("statemsg", "Job >" + job.getString("name") + "< is currently inactive.");
                runRecord.setRunstate("skipped");
                saveResultLog(smartdataurl, collection, storage, returnJson.build(), runRecord, false, false);
                return returnJson.build();
            }

            boolean stoppable = mode != JobMode.PIPELINE || job.getBoolean("stoppable", true);
            synchronized (pipelineLock) {
                if (runRecord.getChainRun().stopBeforeJob(stoppable)) {
                    runRecord.setRunstate("stopped");
                    return returnJson.add("state", "stopped").build();
                }
            }

            runRecord.setRelativePaths(job.getBoolean("relativepaths", false));
            runRecord.setIsolatedTables(job.getBoolean("isolatedtables", false));
            if (runRecord.isRelativePaths() && runRecord.getChainRun().getOutputFolder() == null) {
                returnJson.add("state", "failed");
                returnJson.add("statemsg", "Job has relativepaths=true, but no pipeline outputfolder is configured.");
                runRecord.setRunstate("failed");
                runRecord.setErrorclass("misconfigured");
                runRecord.getChainRun().markFailed();
                JsonObject result = returnJson.build();
                saveResultLog(smartdataurl, collection, storage, result, runRecord, true, false);
                return result;
            }

            // Get jobs action
            final Action jobsaction = getJobAction(job);

            // Jump to next job if this one is misconfigured
            if (jobsaction == null) {
                returnJson.add("state", "failed");
                returnJson.add("statemsg", "There is no action with name >" + job.getString("action", "") + "< implemented.");
                runRecord.setRunstate("failed");
                runRecord.setErrorclass("misconfigured");
                runRecord.getChainRun().markFailed();
                JsonObject result = returnJson.build();
                saveResultLog(smartdataurl, collection, storage, result, runRecord, true, false);
                return result;
            }

            jobsaction.setId(jobid);
            jobsaction.setPreJobsInfo(preJobInfo);

            // Get job parameters
            JsonObjectBuilder result1 = Json.createObjectBuilder();
            JsonArray jobparams = acc.fetchData(storage, collection + "_params", null, "datajob_id,eq," + job.getInt("id"), null, null, null, null, null, result1);
            JsonObject jobparamobj = loadJobParams(jobparams, returnJson);

            // A misconfigured job fails alone instead of aborting the whole schedule
            if (jobparamobj == null) {
                returnJson.add("state", "failed");
                returnJson.add("statemsg", "Job is misconfigured: at least one parameter could not be loaded (see paramError).");
                runRecord.setRunstate("failed");
                runRecord.setErrorclass("misconfigured");
                runRecord.getChainRun().markFailed();
                JsonObject result = returnJson.build();
                saveResultLog(smartdataurl, collection, storage, result, runRecord, true, false);
                return result;
            }

            try {
                jobsaction.setParams(jobparamobj);
                returnJson.add("params", jobparamobj);
            } catch (ActionConfigurationException acex) {
                returnJson.add("state", "failed");
                returnJson.add("statemsg", "Missconfigured action >" + job.getString("action") + "< Action reported: " + acex.getLocalizedMessage());
                runRecord.setRunstate("failed");
                runRecord.setErrorclass("misconfigured");
                runRecord.getChainRun().markFailed();
                JsonObject result = returnJson.build();
                saveResultLog(smartdataurl, collection, storage, result, runRecord, true, false);
                return result;
            }

            // Snapshot the input (replay-fields.md G4): the effective payload
            // of this run = configured params merged with the preJobsInfo
            // handed over by the predecessor. Written to the run record so a
            // replay can restore it without re-deriving.
            JsonObject inputSnapshot = Json.createObjectBuilder()
                    .add("params", jobparamobj)
                    .add("prejobinfo", preJobInfo != null ? preJobInfo : JsonValue.NULL)
                    .build();
            runRecord.setInput(inputSnapshot.toString());
            runRecord.setInputhash(this.inputHash(inputSnapshot));
            returnJson.add("inputhash", runRecord.getInputhash());

            // Pase Job configuration
            LocalDateTime now = LocalDateTime.now();

            // Explicit single runs and pipeline steps are due immediately.
            boolean timed = mode == JobMode.TIMED;
            final LocalDateTime start = timed && job.getString("start", null) != null
                    ? DateTimeParser.parseTimestamp(job.getString("start")).toLocalDateTime()
                    : now;

            final LocalDateTime end = timed && job.getString("stop", null) != null
                    ? DateTimeParser.parseTimestamp(job.getString("stop")).toLocalDateTime()
                    : null;

            long repeatsecs = timed ? job.getInt("repeatsecs", 0) : 0;
            long delay = timed ? this.calculateDelay(start, repeatsecs) : runRecord.getRetry() > 0 ? runRecord.getRetrydelaysecs() : 0;

            if (delay < 0) {
                returnJson.add("state", "skipped");
                returnJson.add("statemsg", "Job not started because start time lies in the past.");
                // A chain hop must not vanish silently.
                if (runRecord.getParentrunid() != null) {
                    runRecord.setRunstate("skipped");
                    saveResultLog(smartdataurl, collection, storage, returnJson.build(), runRecord, false, false);
                }
                return returnJson.build();
            }

            returnJson.add("firstexecution", LocalDateTime.now().plusSeconds(delay).toString());

            int priority = job.getInt("priority", 0);

            JobKey jobCode = new JobKey(smartdataurl, collection, storage, jobid);
            Schedule schedule = new Schedule(mode, repeatsecs != 0);
            schedule.current = runRecord;
            ScheduledExecutorService executor = priority > 0 ? priorityExecutor : executorService;
            // Publish the schedule before its first tick can begin.
            synchronized (pipelineLock) {
                if (runRecord.getChainRun().stopBeforeJob(stoppable)) {
                    runRecord.setRunstate("stopped");
                    return returnJson.add("state", "stopped").build();
                }
                JobSchedules group = jobSchedules.getOrDefault(jobCode, new JobSchedules());
                for (Schedule existing : group.entries) {
                    if (mode == JobMode.ONCE && (existing.running || existing.mode != JobMode.TIMED)) {
                        throw new IllegalStateException("Can't start job >" + jobid + "< because job is already running.");
                    }
                    if (timed && existing.mode == JobMode.TIMED && !existing.future.isDone()) {
                        return returnJson.add("state", existing.running ? "running" : "waiting")
                                .add("statemsg", "Job is already scheduled.").build();
                    }
                }
                Runnable task = () -> {
                    synchronized (group.executionLock) {
                        runJobAsync(jobsaction, smartdataurl, collection, storage, job, jobid, end, jobparamobj, preJobInfo, runRecord, schedule);
                    }
                };
                if (repeatsecs == 0) {
                    returnJson.add("executionmode", "once");
                    schedule.future = executor.schedule(task, delay, TimeUnit.SECONDS);
                } else {
                    returnJson.add("executionmode", "repeating");
                    returnJson.add("executiondelay", delay);
                    schedule.future = priority > 0
                            ? executor.scheduleAtFixedRate(task, delay, repeatsecs, TimeUnit.SECONDS)
                            : executor.scheduleWithFixedDelay(task, delay, repeatsecs, TimeUnit.SECONDS);
                }
                group.entries.add(schedule);
                jobSchedules.put(jobCode, group);
            }
            Logger.log("Job >" + jobid + "< was scheduled. Delay: " + delay + " repeatsecs: " + repeatsecs);
        } catch (SmartDataAccessorException ex) {
            returnJson.add("state", "failed");
            returnJson.add("error", "Error accessing job actions: " + JSONFormatter.escapeForJson(ex.getLocalizedMessage()));
        } catch (JobRunnerException ex) {
            returnJson.add("state", "failed");
            returnJson.add("error", "Error accessing job actions: " + JSONFormatter.escapeForJson(ex.getLocalizedMessage()));
        }
        JsonObject jobuild = returnJson.build();
        return jobuild;
    }

    /**
     * Runs the pipeline from its start job; the chainrunid identifies the run
     * in the log. While an earlier pipeline run shares a job with it, the run
     * waits and starts once those runs are done.
     */
    public JsonObject startPipeline(String smartdataurl, String collection, String storage, long chainid) throws JobRunnerException {
        return this.startPipeline(smartdataurl, collection, storage, chainid, null);
    }

    /** @param timer a timer tick does not queue a second waiting run of the pipeline */
    private JsonObject startPipeline(String smartdataurl, String collection, String storage, long chainid, Schedule timer) throws JobRunnerException {
        try {
            SmartDataAccessor acc = new SmartDataAccessor(smartdataurl);
            JsonObject pipeline = this.loadPipeline(acc, storage, collection, chainid);
            long startjob = pipeline.getJsonNumber("startjob_id").longValue();
            if (!this.isActive(smartdataurl, collection, storage, startjob)) {
                throw new IllegalStateException("The start job >" + startjob + "< of pipeline >" + chainid + "< is inactive.");
            }
            String outputFolder = pipeline.getString("outputfolder", null);
            PipelineRun run = new PipelineRun(smartdataurl, collection, storage, chainid, startjob,
                    this.pipelineJobs(acc, storage, collection, pipeline), new ChainRun(chainid, outputFolder));
            JsonObjectBuilder result = Json.createObjectBuilder().add("pipeline", chainid);
            JsonArrayBuilder waitingfor = Json.createArrayBuilder();
            boolean waits = false;
            synchronized (pipelineLock) {
                if (timer != null && timer.stopped) {
                    return result.add("state", "stopped").build();
                }
                if (timer != null && waitingPipelineRuns.stream().anyMatch(w -> w.inScope(smartdataurl, collection, storage) && w.chainid() == chainid)) {
                    return result.add("state", "skipped")
                            .add("statemsg", "A run of pipeline >" + chainid + "< is already waiting.").build();
                }
                for (PipelineRun other : activePipelineRuns) {
                    if (other.conflicts(run)) {
                        waitingfor.add(other.chainRun().getChainrunid().toString());
                        waits = true;
                    }
                }
                for (PipelineRun other : waitingPipelineRuns) {
                    if (other.conflicts(run)) {
                        waitingfor.add(other.chainRun().getChainrunid().toString());
                        waits = true;
                    }
                }
                (waits ? waitingPipelineRuns : activePipelineRuns).add(run);
            }
            result.add("chainrunid", run.chainRun().getChainrunid().toString());
            if (waits) {
                Logger.log("Pipeline run >" + run.chainRun().getChainrunid() + "< of pipeline >" + chainid + "< waits for runs that share jobs with it.");
                return result.add("state", "waiting").add("waitingfor", waitingfor).build();
            }
            return result.add("state", "started").add("jobs", this.launch(run)).build();
        } catch (SmartDataAccessorException ex) {
            JobRunnerException jrex = new JobRunnerException(ex.getLocalizedMessage());
            jrex.initCause(ex);
            throw jrex;
        }
    }

    private JsonArray launch(PipelineRun run) throws JobRunnerException {
        run.chainRun().onDone(() -> this.pipelineRunDone(run));
        try {
            return this.start(run.smartdataurl(), run.collection(), run.storage(), run.startjob(), null, run.chainRun().newRootRun(run.startjob()));
        } catch (JobRunnerException | RuntimeException ex) {
            this.pipelineRunDone(run);
            throw ex;
        }
    }

    private void pipelineRunDone(PipelineRun run) {
        synchronized (pipelineLock) {
            if (!activePipelineRuns.remove(run)) {
                return;
            }
        }
        if (!run.chainRun().isFailed() && !run.chainRun().isStopped()) {
            try {
                run.chainRun().commitStagedFiles();
            } catch (IOException ex) {
                Logger.log("Could not move staged files for pipeline run >" + run.chainRun().getChainrunid()
                        + "< to outputfolder: " + ex.getLocalizedMessage());
            }
        } else {
            run.chainRun().cleanupStaging();
        }
        Logger.log("Pipeline run >" + run.chainRun().getChainrunid() + "< of pipeline >" + run.chainid() + "< is done.");
        this.startWaitingPipelineRuns();
    }

    /** Starts the waiting runs, in start order, that share no job with an earlier run. */
    private void startWaitingPipelineRuns() {
        List<PipelineRun> next = new ArrayList<>();
        synchronized (pipelineLock) {
            List<PipelineRun> earlier = new ArrayList<>(activePipelineRuns);
            for (Iterator<PipelineRun> it = waitingPipelineRuns.iterator(); it.hasNext();) {
                PipelineRun waiting = it.next();
                if (earlier.stream().noneMatch(waiting::conflicts)) {
                    it.remove();
                    activePipelineRuns.add(waiting);
                    next.add(waiting);
                }
                earlier.add(waiting);
            }
        }
        for (PipelineRun run : next) {
            CompletableFuture.runAsync(() -> {
                try {
                    Logger.log("Starting waiting pipeline run >" + run.chainRun().getChainrunid() + "< of pipeline >" + run.chainid() + "<.");
                    this.launch(run);
                } catch (JobRunnerException | RuntimeException ex) {
                    Logger.log("Could not start waiting pipeline run >" + run.chainRun().getChainrunid() + "<: " + ex.getLocalizedMessage());
                }
            });
        }
    }

    private JsonObject loadPipeline(SmartDataAccessor acc, String storage, String collection, long chainid) throws SmartDataAccessorException {
        JsonArray pipelines = acc.fetchData(storage, collection + "_pipelines", null, "id,eq," + chainid, null, null, null, null, null, Json.createObjectBuilder());
        if (pipelines.isEmpty()) {
            throw new NoSuchElementException("There is no pipeline >" + chainid + "<.");
        }
        return pipelines.getJsonObject(0);
    }

    /** The start job and every job on an edge of the pipeline. */
    private Set<Long> pipelineJobs(SmartDataAccessor acc, String storage, String collection, JsonObject pipeline) throws SmartDataAccessorException {
        Set<Long> jobs = new HashSet<>(List.of(pipeline.getJsonNumber("startjob_id").longValue()));
        for (JsonObject edge : acc.fetchData(storage, collection + "_edges", null, "chainid,eq," + pipeline.getJsonNumber("id").longValue(), null, null, null, null, null, Json.createObjectBuilder()).getValuesAs(JsonObject.class)) {
            jobs.add(edge.getJsonNumber("pre_job_id").longValue());
            jobs.add(edge.getJsonNumber("post_job_id").longValue());
        }
        return jobs;
    }

    public JsonObject stopPipeline(String smartdataurl, String collection, String storage, long chainid) throws JobRunnerException {
        JsonObjectBuilder result = Json.createObjectBuilder().add("pipeline", chainid);
        try {
            SmartDataAccessor acc = new SmartDataAccessor(smartdataurl);
            Set<Long> jobs = this.pipelineJobs(acc, storage, collection, this.loadPipeline(acc, storage, collection, chainid));
            Set<Long> stoppable = jobs.stream()
                    .filter(job -> this.isStoppable(smartdataurl, collection, storage, job))
                    .collect(Collectors.toSet());
            if (stoppable.isEmpty()) {
                throw new IllegalStateException("Pipeline >" + chainid + "< has no stoppable job.");
            }

            JsonArrayBuilder cancelled = Json.createArrayBuilder();
            JsonArrayBuilder stopped = Json.createArrayBuilder();
            boolean stopping = false;
            synchronized (pipelineLock) {
                Schedule timer = pipelineTimers.remove(new JobKey(smartdataurl, collection, storage, chainid));
                result.add("timer", timer != null && timer.stop(true) ? "stopped" : "none");
                waitingPipelineRuns.removeIf(waiting -> {
                    boolean ours = waiting.inScope(smartdataurl, collection, storage) && waiting.chainid() == chainid;
                    if (ours) {
                        cancelled.add(waiting.chainRun().getChainrunid().toString());
                    }
                    return ours;
                });
                Set<ChainRun> owners = new HashSet<>();
                for (PipelineRun active : activePipelineRuns) {
                    if (active.inScope(smartdataurl, collection, storage) && active.chainid() == chainid) {
                        active.chainRun().requestStop();
                        owners.add(active.chainRun());
                    }
                }
                for (Entry<JobKey, JobSchedules> entry : new ArrayList<>(jobSchedules.entrySet())) {
                    for (Schedule schedule : List.copyOf(entry.getValue().entries)) {
                        RunRecord run = schedule.current;
                        if (!owners.contains(run.getChainRun()) || schedule.actionFinished || schedule.future.isDone()) {
                            continue;
                        }
                        if (!stoppable.contains(run.getJobid())) {
                            stopping |= schedule.running;
                            continue;
                        }
                        run.getChainRun().stop();
                        if (cancelSchedule(entry.getKey(), schedule, true)) {
                            stopped.add(run.getJobid());
                        }
                    }
                }
                stopping |= owners.stream().anyMatch(owner -> !owner.isStopped());
            }
            result.add("cancelledruns", cancelled);
            this.startWaitingPipelineRuns();
            return result.add("stoppedjobs", stopped).add("state", stopping ? "stopping" : "stopped").build();
        } catch (SmartDataAccessorException ex) {
            JobRunnerException jrex = new JobRunnerException(ex.getLocalizedMessage());
            jrex.initCause(ex);
            throw jrex;
        }
    }

    private boolean isActive(String smartdataurl, String collection, String storage, long jobid) {
        return this.jobFlag(smartdataurl, collection, storage, jobid, "active", false);
    }

    public boolean isStoppable(String smartdataurl, String collection, String storage, long jobid) {
        return this.jobFlag(smartdataurl, collection, storage, jobid, "stoppable", true);
    }

    /** Reads a flag of the job fresh from the database; a read error counts as true. */
    private boolean jobFlag(String smartdataurl, String collection, String storage, long jobid, String flag, boolean missing) {
        try {
            JsonArray jobs = new SmartDataAccessor(smartdataurl).fetchData(storage, collection, null, "id,eq," + jobid, null, null, null, null, null, Json.createObjectBuilder());
            return !jobs.isEmpty() && jobs.getJsonObject(0).getBoolean(flag, missing);
        } catch (SmartDataAccessorException ex) {
            Logger.log("Could not read " + flag + " of job >" + jobid + "<: " + ex.getLocalizedMessage());
            return true;
        }
    }

    /** Schedules the pipelines with timerenabled; each tick starts the pipeline. */
    private void schedulePipelines(String smartdataurl, String collection, String storage, SmartDataAccessor acc) throws SmartDataAccessorException {
        for (JsonObject pipeline : acc.fetchData(storage, collection + "_pipelines", null, null, null, null, null, null, null, Json.createObjectBuilder()).getValuesAs(JsonObject.class)) {
            if (!pipeline.getBoolean("timerenabled", false)) {
                continue;
            }
            long id = pipeline.getJsonNumber("id").longValue();
            LocalDateTime start = pipeline.getString("timerstart", null) != null
                    ? DateTimeParser.parseTimestamp(pipeline.getString("timerstart")).toLocalDateTime() : LocalDateTime.now();
            LocalDateTime end = pipeline.getString("timerstop", null) != null
                    ? DateTimeParser.parseTimestamp(pipeline.getString("timerstop")).toLocalDateTime() : null;
            long repeatsecs = pipeline.getInt("timerrepeatsecs", 0);
            long delay = this.calculateDelay(start, repeatsecs);
            if (delay < 0) {
                continue;
            }
            JobKey code = new JobKey(smartdataurl, collection, storage, id);
            Schedule schedule = new Schedule(JobMode.TIMED, repeatsecs != 0);
            Runnable tick = () -> {
                if (end != null && LocalDateTime.now().isAfter(end)) {
                    synchronized (pipelineLock) {
                        schedule.stop(false);
                        pipelineTimers.remove(code, schedule);
                    }
                    return;
                }
                try {
                    this.startPipeline(smartdataurl, collection, storage, id, schedule);
                } catch (JobRunnerException | RuntimeException ex) {
                    // Must not escape: an exception would end the repeating timer.
                    Logger.log("Could not start pipeline >" + id + "<: " + ex.getLocalizedMessage());
                }
            };
            ScheduledExecutorService executor = pipeline.getInt("priority", 0) > 0 ? priorityExecutor : executorService;
            synchronized (pipelineLock) {
                Schedule existing = pipelineTimers.get(code);
                if (existing != null && !existing.future.isDone()) {
                    continue;
                }
                schedule.future = repeatsecs == 0
                        ? executor.schedule(tick, delay, TimeUnit.SECONDS)
                        : executor.scheduleWithFixedDelay(tick, delay, repeatsecs, TimeUnit.SECONDS);
                pipelineTimers.put(code, schedule);
            }
        }
    }

    /**
     * Computes the SHA-256 hex digest of the run input snapshot. Used as a
     * cheap equality check between runs (replay-fields.md §3.2 inputhash).
     */
    private String inputHash(JsonObject inputSnapshot) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            byte[] digest = md.digest(inputSnapshot.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8));
            StringBuilder hex = new StringBuilder();
            for (byte b : digest) {
                hex.append(String.format("%02x", b));
            }
            return hex.toString();
        } catch (NoSuchAlgorithmException ex) {
            // Every JVM must provide SHA-256; fall back to an unhashed marker
            return "";
        }
    }

    /**
     * Calculates the seconds until next start
     *
     * @param start Configured start time
     * @return
     */
    private long calculateDelay(LocalDateTime start, long seconds) {
        LocalDateTime now = LocalDateTime.now();
        Duration sec = Duration.ofSeconds(seconds);

        // Prüfen, ob start vor now liegt
        if (start.isBefore(now)) {
            if (seconds != 0) {
                // Berechne die Zeitdifferenz zwischen start und now in Sekunden
                long elapsedSeconds = Duration.between(start, now).getSeconds();

                // Berechne die nächste start-Zeit in der Zukunft
                long missedIntervals = (elapsedSeconds + sec.getSeconds() - 1) / sec.getSeconds(); // Aufrunden
                start = start.plusSeconds(missedIntervals * sec.getSeconds());
            }
        }

        return now.until(start, ChronoUnit.SECONDS);
    }

    /**
     * Saves the result in database
     *
     * @param smartdataurl URL to the SmartData Instance that contains job
     * informations
     * @param collection Name of the collection contianing job informations
     * @param storage Storage containing job informations
     * @param result JsonObject with results
     * @param run The run, it knows its job
     * @param haserror If an error was detected
     * @param wastimeout If an timeout occured
     */
    private void saveResultLog(String smartdataurl, String collection, String storage, JsonObject result, RunRecord run, boolean haserror, boolean wastimeout) throws JobRunnerException {
        Logger.log();
        SmartDataAccessor acc = new SmartDataAccessor(smartdataurl);
        try {
            acc.saveRunLog(storage, collection, result, run, haserror, wastimeout);
        } catch (SmartDataAccessorException ex) {
            JobRunnerException jrex = new JobRunnerException(ex.getLocalizedMessage());
            jrex.initCause(ex);
            throw jrex;
        }
    }

    /**
     * Gets and starts a jobchain from a job with its result
     *
     * @param smartdataurl URL to the SmartData Instance that contains job
     * informations
     * @param collection Name of the collection contianing job informations
     * @param storage Storage containing job informations
     * @param jobinfo Jobs information including a "result" object
     * @return List of chained jobs and their results
     * @throws JobRunnerException
     */
    public JsonArrayBuilder startJobChain(String smartdataurl, String collection, String storage, JsonObject jobinfo) throws JobRunnerException {
        return this.startJobChain(smartdataurl, collection, storage, jobinfo, null);
    }

    /**
     * Gets and starts a jobchain from a job with its result. When the run
     * identities of the triggering run are given, successor runs inherit
     * chainrunid and derive parentrunid/step from it (replay-fields.md G2).
     *
     * @param parentrun Run record of the triggering run; null = unknown (old
     * callers)
     * @param chainEdge The datajobs_edges row of the triggered edge; may be
     * null (old callers), then chain settings default
     */
    private JsonArrayBuilder startJobChain(String smartdataurl, String collection, String storage, JsonObject jobinfo, RunRecord parentrun) throws JobRunnerException {
        Logger.log();
        JsonArrayBuilder results = Json.createArrayBuilder();

        JsonNumber pre_job_id_json = jobinfo.getJsonNumber("id");
        if (pre_job_id_json == null) {
            throw new JobRunnerException("Could not start job chain: Id of previous job is missing.");
        }
        Long pre_job_id = pre_job_id_json.longValue();

        // A run outside any chain starts no successors.
        if (parentrun == null || parentrun.getChainid() == null || parentrun.getChainRun().isStopped()) {
            return results;
        }
        UUID parentrunid = parentrun.getRunid();

        // Get job chain for job
        SmartDataAccessor acc = new SmartDataAccessor(smartdataurl);
        try {
            JsonObjectBuilder result = Json.createObjectBuilder();
            // Jobs array from database
            JsonArray chainedjobs = acc.fetchData(storage, collection + "_edges", null, "pre_job_id,eq," + pre_job_id, null, null, null, null, null, result);
            JsonObject resultObj = jobinfo.getJsonObject("result");
            boolean preFailed = resultObj != null && RunOutcome.from(resultObj).isError();

            // Apply the chain-wide failure policy before any successor can start.
            if (preFailed) {
                for (JsonObject edge : chainedjobs.getValuesAs(JsonObject.class)) {
                    if (parentrun.getChainid().equals(chainidOf(edge)) && edge.getBoolean("active")
                            && "fail".equals(edge.getString("onerror", "skip"))) {
                        parentrun.getChainRun().stop();
                        long successorId = edge.getJsonNumber("post_job_id").longValue();
                        Logger.log("Stopped chain run because the predecessor failed and edge to job >" + successorId + "< has onerror=fail.");
                        results.add("Stopped chain run because the predecessor failed and edge to job >" + successorId + "< has onerror=fail.");
                        return results;
                    }
                }
            }

            for (JsonObject jobparam : chainedjobs.getValuesAs(JsonObject.class)) {
                if (parentrun.getChainRun().isStopped()) {
                    break;
                }
                Long post_job_id = jobparam.getJsonNumber("post_job_id").longValue();
                if (!parentrun.getChainid().equals(chainidOf(jobparam))) {
                    continue;
                }
                if (!jobparam.getBoolean("active")) {
                    results.add("Did not execute chained job >" + post_job_id + "< because chain element is deactivated.");
                    continue;
                }
                String checkkey = jobparam.getString("checkkey", null);
                String checkvalue = jobparam.getString("checkvalue", null);
                String checkchanged = jobparam.getString("checkchanged", null);
                String onerror = jobparam.getString("onerror", "skip");
                String runon = jobparam.getString("runon", "always");
                Logger.log("Checking checkkey >" + checkkey + "< for checkvalue >" + checkvalue + "< and checkchanged >" + checkchanged + "<");

                // --- onerror policy (replay-fields.md 3.3) ---------------
                // skip (default) keeps today's behaviour: the configured
                // condition (checkkey/checkvalue or none) decides whether the
                // successor runs - an edge may intentionally react to a
                // failed state. Only onerror=fail actively stops the chain run
                // when the predecessor failed; onerror=run forces the successor
                // to start despite the failure (compensation/cleanup job).
                if (("success".equals(runon) && preFailed) || ("error".equals(runon) && !preFailed)) {
                    results.add("Did not execute chained job >" + post_job_id + "< because the edge runs on " + runon + ".");
                    continue;
                }
                boolean forceStartOnError = preFailed && "run".equals(onerror);

                // Check condition
                if (!forceStartOnError && checkkey != null) {
                    if (resultObj == null || !resultObj.containsKey(checkkey)) {
                        // replay-fields.md §6.4: this was a SILENT no-op. Report it consistently.
                        Logger.log("Did not start chained job >" + post_job_id + "< because checkkey >" + checkkey + "< is not part of the result.");
                        results.add("Did not execute chained job >" + post_job_id + "< because checkkey >" + checkkey + "< is not part of the predecessors result.");
                        continue;
                    }
                    JsonValue resultValue = resultObj.get(checkkey);
                    if (matchesCheckValue(resultValue, checkvalue)) {
                        // Check if state has changed
                        if (checkchanged != null && !this.checkChanged(smartdataurl, collection, storage, checkchanged, jobinfo, parentrunid)) {
                            Logger.log("Did not execute chained job >" + post_job_id + "< because result >" + checkchanged + "< has not changed.");
                            results.add("Did not execute chained job >" + post_job_id + "< because result >" + checkchanged + "< has not changed.");
                            continue;
                        }
                        Logger.log("Starting chained job >" + post_job_id + "< because of checkkey and statechange");
                        this.startSuccessor(smartdataurl, collection, storage, post_job_id, jobinfo, parentrun, jobparam, results);
                    } else {
                        Logger.log("Did not start chained job >" + post_job_id + "< because result >" + checkkey + "< has not expected value >" + checkvalue + "< but >" + resultValue.toString() + "<.");
                        results.add("Did not execute chained job >" + post_job_id + "< because result >" + checkkey + "< has not expected value >" + checkvalue + "< but >" + resultValue.toString() + "<.");
                    }
                } // Check state change
                else if (!forceStartOnError && checkchanged != null) {
                    // Check if state has changed
                    if (this.checkChanged(smartdataurl, collection, storage, checkchanged, jobinfo, parentrunid)) {
                        Logger.log("Starting chained job >" + post_job_id + "< because of statechange");
                        this.startSuccessor(smartdataurl, collection, storage, post_job_id, jobinfo, parentrun, jobparam, results);
                    } else {
                        Logger.log("Did not execute chained job >" + post_job_id + "< because result >" + checkchanged + "< has not changed.");
                        results.add("Did not execute chained job >" + post_job_id + "< because result >" + checkchanged + "< has not changed.");
                    }
                } else {
                    if (forceStartOnError) {
                        Logger.log("Starting chained job >" + post_job_id + "< because onerror=run (predecessor failed).");
                        this.startSuccessor(smartdataurl, collection, storage, post_job_id, jobinfo, parentrun, jobparam, results);
                        results.add("Executed chained job >" + post_job_id + "< because onerror=run overrides the condition after a predecessor failure.");
                    } else {
                        Logger.log("Starting chained job >" + post_job_id + "< without dependency in checkkey and statechange");
                        this.startSuccessor(smartdataurl, collection, storage, post_job_id, jobinfo, parentrun, jobparam, results);
                        results.add("Executed chained job >" + post_job_id + "< because there is no condition configured.");
                    }
                }
            }
        } catch (SmartDataAccessorException ex) {
            JobRunnerException jrex = new JobRunnerException(ex.getLocalizedMessage());
            jrex.initCause(ex);
            throw jrex;
        }
        return results;
    }

    private void startSuccessor(String smartdataurl, String collection, String storage, long post_job_id, JsonObject jobinfo, RunRecord parentrun, JsonObject chainEdge, JsonArrayBuilder results) throws JobRunnerException {
        SmartDataAccessor acc = new SmartDataAccessor(smartdataurl);
        try {
            JsonObjectBuilder fetchResult = Json.createObjectBuilder();
            JsonArray postjobs = acc.fetchData(storage, collection, null, "id,eq," + post_job_id, null, null, null, null, null, fetchResult);
            if (postjobs.isEmpty()) {
                results.add("Did not execute chained job >" + post_job_id + "< because its definition could not be loaded.");
                return;
            }
            JsonObject postjob = postjobs.getJsonObject(0);
            int maxchaindepth = postjob.getInt("maxchaindepth", 0);
            if (maxchaindepth > 0 && parentrun.getStep() + 1 > maxchaindepth) {
                Logger.log("Did not start chained job >" + post_job_id + "< because chain depth >" + (parentrun.getStep() + 1) + "< exceeds maxchaindepth >" + maxchaindepth + "< of the job.");
                results.add("Did not execute chained job >" + post_job_id + "< because the maximum chain depth >" + maxchaindepth + "< would be exceeded.");
                return;
            }

            RunRecord successorRun = parentrun.getChainRun().newRun(parentrun, post_job_id);
            successorRun.setAttempt(this.countAttempts(smartdataurl, collection, storage, post_job_id, parentrun.getChainrunid()) + 1);
            if (chainEdge != null) {
                successorRun.setRetryPolicy(chainEdge.getInt("maxretries", 0), chainEdge.getInt("retrydelaysecs", 0));
            }

            JsonObject preJobInfo = jobinfo;
            if (chainEdge != null && !chainEdge.getBoolean("propagateinput", true)) {
                Logger.log("Starting chained job >" + post_job_id + "< without preJobsInfo because the edge has propagateinput=false.");
                preJobInfo = null;
            }

            JsonArray chainjobinfos = this.start(smartdataurl, collection, storage, post_job_id, preJobInfo, successorRun);
            results.add(chainjobinfos);
        } catch (SmartDataAccessorException ex) {
            JobRunnerException jrex = new JobRunnerException(ex.getLocalizedMessage());
            jrex.initCause(ex);
            throw jrex;
        }
    }

    /**
     * Counts the runs a job already had within one chain run (for the
     * attempt counter). Returns 0 when the log cannot be read; the attempt
     * number is diagnostic, not load-bearing, so a read failure must not
     * abort the chain.
     */
    private int countAttempts(String smartdataurl, String collection, String storage, Long jobid, UUID chainrunid) {
        if (chainrunid == null) {
            return 0;
        }
        try {
            SmartDataAccessor acc = new SmartDataAccessor(smartdataurl);
            JsonArray runs = acc.fetchRunsOfChain(storage, collection, chainrunid);
            int count = 0;
            for (JsonObject run : runs.getValuesAs(JsonObject.class)) {
                if (run.getJsonNumber("datajob_id") != null && run.getJsonNumber("datajob_id").longValue() == jobid) {
                    count++;
                }
            }
            return count;
        } catch (Exception ex) {
            Logger.log("Could not count attempts for job >" + jobid + "<: " + ex.getLocalizedMessage());
            return 0;
        }
    }

    /** Compare against the last log entry for this job before the triggering run. */
    private boolean checkChanged(String smartdataurl, String collection, String storage, String attribute, JsonObject jobinfo, UUID runid) throws SmartDataAccessorException {
        SmartDataAccessor acc = new SmartDataAccessor(smartdataurl);
        String log = collection + "_log";
        JsonObjectBuilder meta = Json.createObjectBuilder();
        JsonArray current = acc.fetchData(storage, log, "id", "runid,eq," + runid, null, null, null, null, 1L, meta);
        if (current.isEmpty()) {
            return true;
        }

        // Anchor at this entry even if another run has already written a newer result.
        String filter = "datajob_id,eq," + jobinfo.getJsonNumber("id") + ";id,lt," + current.getJsonObject(0).getJsonNumber("id");
        JsonArray previous = acc.fetchData(storage, log, "result", filter, null, null, null, "id,DESC", 1L, meta);
        if (previous.isEmpty()) {
            return true;
        }
        String stored = previous.getJsonObject(0).getString("result", null);
        if (stored == null) {
            return true;
        }
        try (JsonReader reader = Json.createReader(new StringReader(stored))) {
            JsonValue before = reader.readObject().get(attribute);
            JsonValue after = jobinfo.getJsonObject("result").get(attribute);
            return !Objects.equals(before, after);
        } catch (JsonException ex) {
            return true;
        }
    }

    public void shutdownSmartDataJobs() {
        this.stopAllJobs();

        if (executorService != null) {
            executorService.shutdown();
            try {
                if (!executorService.awaitTermination(5, TimeUnit.SECONDS)) {
                    executorService.shutdownNow();
                }
            } catch (InterruptedException e) {
                executorService.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }

        if (priorityExecutor != null) {
            priorityExecutor.shutdown();
            try {
                if (!priorityExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
                    priorityExecutor.shutdownNow();
                }
            } catch (InterruptedException e) {
                priorityExecutor.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * Stops the execution of all jobs and schedules
     *
     * @return State information
     */
    public JsonObject stopAllJobs() {
        Logger.log("Shutting down schedules jobs...");
        JsonObjectBuilder result = Json.createObjectBuilder();

        synchronized (pipelineLock) {
            waitingPipelineRuns.clear();
            activePipelineRuns.forEach(run -> run.chainRun().stop());
            for (Entry<JobKey, Schedule> entry : pipelineTimers.entrySet()) {
                if (entry.getValue().stop(true)) {
                    result.add("Job >pipeline:" + entry.getKey().displayCode() + "<", "stopped");
                }
            }
            pipelineTimers.clear();
            for (Entry<JobKey, JobSchedules> entry : new ArrayList<>(jobSchedules.entrySet())) {
                for (Schedule schedule : List.copyOf(entry.getValue().entries)) {
                    if (cancelSchedule(entry.getKey(), schedule, true)) {
                        result.add("Job >" + entry.getKey().displayCode() + "<", "stopped");
                    }
                }
            }
        }

        result.add("state", "stopped");
        result.add("statemsg", "All running jobs are gracefully stopped.");
        return result.build();
    }

    /**
     * Shutdown a single job
     */
    public JsonObject stopJob(String smartdataurl, String collection, String storage, Long job_id) {
        return this.stopJob(smartdataurl, collection, storage, job_id, null);
    }

    /** Stops a single job and logs the stop under the given run, or a new root run. */
    public JsonObject stopJob(String smartdataurl, String collection, String storage, Long job_id, RunRecord run) {
        JsonObjectBuilder result = Json.createObjectBuilder();
        JobKey jobCode = new JobKey(smartdataurl, collection, storage, job_id);
        boolean logStop = false;
        synchronized (pipelineLock) {
            JobSchedules group = jobSchedules.get(jobCode);
            if (group != null) {
                for (Schedule schedule : List.copyOf(group.entries)) {
                    // A tick expiring itself only cancels its own timer.
                    if ((run == null || schedule.current == run) && cancelSchedule(jobCode, schedule, run == null)) {
                        result.add("Job >" + jobCode.displayCode() + "<", "stopped");
                        logStop |= run != null || !schedule.running;
                    }
                }
            }
        }
        if (logStop) {
            JsonObject stoplog = Json.createObjectBuilder()
                    .add("state", "stopped")
                    .add("statemsg", "Job execution was stopped.").build();
            RunRecord stoplogRun = run != null ? run : new ChainRun(null).newRootRun(job_id);
            stoplogRun.setRunstate("stopped");
            try {
                saveResultLog(smartdataurl, collection, storage, stoplog, stoplogRun, false, false);
            } catch (JobRunnerException ex) {
                result.add("error", "Could not save stop in log: " + JSONFormatter.escapeForJson(ex.getLocalizedMessage()));
            }
        }
        result.add("state", "stopped");
        return result.build();
    }

    /**
     * Checks if a job is running
     *
     * @return true if job with id is running, false otherwise
     */
    public boolean jobIsRunning(String smartdataurl, String collection, String storage, Long job_id) {
        synchronized (pipelineLock) {
            JobSchedules group = jobSchedules.get(new JobKey(smartdataurl, collection, storage, job_id));
            return group != null && group.entries.stream().anyMatch(schedule -> schedule.running || !schedule.future.isDone());
        }
    }

    // Called with pipelineLock held. Keep executing tasks registered until their worker exits.
    private boolean cancelSchedule(JobKey code, Schedule schedule, boolean interrupt) {
        if (!schedule.stop(interrupt)) {
            return false;
        }
        if (!schedule.running) {
            forgetSchedule(code, schedule);
            schedule.current.close();
        }
        return true;
    }

    private void forgetSchedule(JobKey code, Schedule schedule) {
        JobSchedules group = jobSchedules.get(code);
        if (group != null && group.entries.remove(schedule) && group.entries.isEmpty()) {
            jobSchedules.remove(code);
        }
    }

    /**
     * Generates a job identifier (id is not enough because jobs can be defined
     * in more instances of SmartData)
     */
    public String getJobCode(String smartdataurl, String collection, String storage, Long job_id) {
        return new JobKey(smartdataurl, collection, storage, job_id).displayCode();
    }

    /** Capture queue admission and job schedules together. Read SmartData after releasing the runner lock. */
    public JsonObject getStates(String smartdataurl, String collection, String storage) throws SmartDataAccessorException {
        JobStates states = new JobStates();
        synchronized (pipelineLock) {
            for (PipelineRun run : activePipelineRuns) {
                if (run.inScope(smartdataurl, collection, storage)) {
                    states.active(run.chainid(), run.chainRun().getChainrunid());
                }
            }
            for (PipelineRun run : waitingPipelineRuns) {
                if (run.inScope(smartdataurl, collection, storage)) {
                    states.waiting(run.chainid(), run.chainRun().getChainrunid());
                }
            }
            jobSchedules.forEach((key, group) -> {
                if (key.url().equals(smartdataurl) && key.collection().equals(collection) && key.storage().equals(storage)) {
                    for (Schedule schedule : group.entries) {
                        if (schedule.running || !schedule.future.isDone()) {
                            states.scheduled(schedule.current, schedule.running);
                        }
                    }
                }
            });
        }
        return states.toJson(new SmartDataAccessor(smartdataurl), storage, collection);
    }

    public JsonObject setActiveOfJob(String smartdataurl, String collection, String storage, Long job_id, boolean active) {
        JsonObjectBuilder result = Json.createObjectBuilder();
        JsonObject updateJob = Json.createObjectBuilder()
                .add("id", job_id)
                .add("active", active).build();
        SmartDataAccessor acc = new SmartDataAccessor(smartdataurl);
        result.add("job_id", job_id);
        try {
            acc.updateData(collection, storage, updateJob);
            result.add("status", "updated")
                    .add("active", active);
        } catch (SmartDataAccessorException ex) {
            result.add("error", "Could not update column active to >" + active + "< of Job >" + job_id + "<");
        }
        return result.build();
    }

    /** Plans a replay from the requested run, defaulting to the first unfinished run. */
    public JsonObject replayPlan(String smartdataurl, String collection, String storage, UUID chainrunid, UUID fromrunid) throws JobRunnerException {
        SmartDataAccessor acc = new SmartDataAccessor(smartdataurl);
        try {
            JsonArray runs = acc.fetchRunsOfChain(storage, collection, chainrunid);
            return buildReplayPlan(acc, storage, collection, chainrunid, fromrunid, runs, Instant.now());
        } catch (SmartDataAccessorException ex) {
            JobRunnerException jrex = new JobRunnerException(ex.getLocalizedMessage());
            jrex.initCause(ex);
            throw jrex;
        }
    }

    static JsonObject buildReplayPlan(SmartDataAccessor acc, String storage, String collection, UUID chainrunid,
            UUID fromrunid, JsonArray runs, Instant now) {
        JsonObjectBuilder plan = Json.createObjectBuilder();
        plan.add("chainrunid", chainrunid.toString());
        plan.add("runs", runs);

        UUID resumePoint = fromrunid;
        if (resumePoint == null) {
            for (JsonObject curRun : runs.getValuesAs(JsonObject.class)) {
                String runstate = curRun.getString("runstate", "");
                if (Set.of("failed", "error", "timeout", "skipped").contains(runstate) && curRun.containsKey("runid")) {
                    resumePoint = UUID.fromString(curRun.getString("runid"));
                    break;
                }
            }
        }
        if (resumePoint == null) {
            plan.add("state", "nothing to resume");
            plan.add("plan", Json.createArrayBuilder().build());
            return plan.build();
        }
        plan.add("resumePointRunId", resumePoint.toString());
        plan.add("resumePointGiven", fromrunid != null);

        Map<String, JsonObject> runsById = new HashMap<>();
        for (JsonObject run : runs.getValuesAs(JsonObject.class)) {
            if (!(run.get("datajob_id") instanceof JsonNumber)) {
                throw new IllegalArgumentException("Invalid datajob_id for run " + run.getString("runid", "unknown"));
            }
            if (run.containsKey("runid")) {
                runsById.put(run.getString("runid"), run);
            }
        }
        JsonObject resumeRun = runsById.get(resumePoint.toString());
        if (resumeRun == null) {
            throw new IllegalArgumentException("fromrunid does not belong to this chain run");
        }
        Map<Long, ReplayJob> jobs = new HashMap<>();
        Set<String> rerun = new HashSet<>();
        Set<String> reused = new HashSet<>();
        Map<String, ResultReusePolicy.Decision> inputs = new HashMap<>();
        String effectiveResume = resumePoint.toString();
        int resumeIndex = runs.indexOf(resumeRun);

        // The log is ordered by step. Visit children first so each branch can request its dependencies.
        for (int i = runs.size() - 1; i >= 0; i--) {
            JsonObject run = runs.getJsonObject(i);
            String id = run.getString("runid", null);
            if (id == null) {
                continue;
            }
            int step = run.getInt("step", 0);
            String state = run.getString("runstate", "");
            boolean unfinished = !Set.of("finished", "replayed", "retried").contains(state);
            if (!rerun.contains(id) && !id.equals(resumePoint.toString()) && !(i >= resumeIndex && unfinished)) {
                continue;
            }
            rerun.add(id);
            effectiveResume = id;
            String source = run.getString("inputfromrunid", run.getString("parentrunid", null));
            if (source == null) {
                continue;
            }
            JsonObject parent = runsById.get(source);
            if (parent == null || parent.getInt("step", 0) >= step) {
                throw new IllegalArgumentException("Invalid predecessor " + source + " for run " + id);
            }
            long jobId = parent.getJsonNumber("datajob_id").longValue();
            ResultReusePolicy.Decision decision;
            try {
                ReplayJob job = jobs.get(jobId);
                if (job == null) {
                    job = loadReplayJob(acc, storage, collection, jobId);
                    jobs.put(jobId, job);
                }
                JsonObject edge = job.edges().get(run.getJsonNumber("datajob_id").longValue());
                boolean ranElsewhere = parent.get("id") instanceof JsonNumber logid
                        && acc.ranElsewhereSince(storage, collection, jobId, chainrunid, logid.longValue());
                decision = ResultReusePolicy.decide(parent, run, job.definition(), edge, now, ranElsewhere);
            } catch (SmartDataAccessorException ex) {
                Logger.log("Could not load reuse policy for job " + jobId + ": " + ex.getMessage());
                decision = ResultReusePolicy.rerun("could not load the job or its chain edges");
            }
            inputs.put(id, decision);
            switch (decision.verdict()) {
                case RERUN -> rerun.add(source);
                case REUSE -> reused.add(source);
            }
        }
        plan.add("effectiveResumePointRunId", effectiveResume);
        plan.add("reuseCheckedAt", now.toString());

        JsonArrayBuilder planSteps = Json.createArrayBuilder();
        for (int i = 0; i < runs.size(); i++) {
            JsonObject planRun = runs.getJsonObject(i);
            JsonObjectBuilder planStep = Json.createObjectBuilder();
            if (planRun.containsKey("runid")) {
                planStep.add("runid", planRun.getString("runid"));
            }
            planStep.add("datajob_id", planRun.getJsonNumber("datajob_id"));
            int step = planRun.getInt("step", 0);
            planStep.add("step", step);
            String runstate = planRun.getString("runstate", null);
            planStep.add("runstate", runstate != null ? runstate : "unknown");

            String id = planRun.getString("runid", null);
            String action = "skip";
            if (rerun.contains(id)) {
                action = "re-execute";
            } else if (reused.contains(id)) {
                action = "reuse";
            } else if ("retried".equals(runstate)) {
                planStep.add("reason", "a later attempt replaced this run");
            } else if (i > resumeIndex && ("finished".equals(runstate) || "replayed".equals(runstate))) {
                planStep.add("reason", "already completed; rerunning this step requires force");
            } else if (i < resumeIndex && !"finished".equals(runstate) && !"replayed".equals(runstate)) {
                planStep.add("reason", "before the selected resume point and outside its required dependencies");
            }
            planStep.add("action", action);
            if (planRun.containsKey("input")) {
                planStep.add("inputSnapshotAvailable", true);
            }
            ResultReusePolicy.Decision input = inputs.get(id);
            if (input != null) {
                JsonObjectBuilder reuse = Json.createObjectBuilder()
                        .add("verdict", input.verdict().name().toLowerCase(Locale.ROOT))
                        .add("reason", input.reason());
                if (input.validUntil() != null) {
                    reuse.add("validuntil", input.validUntil().toString());
                }
                planStep.add("reuse", reuse);
                planStep.add("resultreused", input.verdict() == ResultReusePolicy.Verdict.REUSE);
                if (input.preJobInfo() != null) {
                    planStep.add("inputfromrunid", input.inputFromRunId().toString());
                    planStep.add("prejobinfo", input.preJobInfo());
                } else if (input.verdict() == ResultReusePolicy.Verdict.NOT_NEEDED) {
                    planStep.addNull("prejobinfo");
                }
            }
            planSteps.add(planStep);
        }
        plan.add("plan", planSteps);
        return plan.build();
    }

    private record ReplayJob(JsonObject definition, Map<Long, JsonObject> edges) {}

    private static ReplayJob loadReplayJob(SmartDataAccessor acc, String storage, String collection, long id)
            throws SmartDataAccessorException {
        JsonArray jobs = acc.fetchData(storage, collection, null, "id,eq," + id,
                null, null, null, null, null, Json.createObjectBuilder());
        JsonArray edges = acc.fetchData(storage, collection + "_edges", null, "pre_job_id,eq," + id,
                null, null, null, null, null, Json.createObjectBuilder());
        Map<Long, JsonObject> outgoing = new HashMap<>();
        for (JsonObject edge : edges.getValuesAs(JsonObject.class)) {
            if (edge.getBoolean("active", false) && edge.get("post_job_id") instanceof JsonNumber postId) {
                long post = postId.longValue();
                // Parallel edges are ambiguous because the log only identifies the jobs.
                outgoing.put(post, outgoing.containsKey(post) ? null : edge);
            }
        }
        return new ReplayJob(jobs.isEmpty() ? null : jobs.getJsonObject(0), outgoing);
    }

    /** Declared side effects of every job, or of one job when jobid is given. */
    public JsonArray getEffects(String smartdataurl, String collection, String storage, Long jobid) throws SmartDataAccessorException {
        SmartDataAccessor acc = new SmartDataAccessor(smartdataurl);
        String filter = jobid == null ? null : "id,eq," + jobid;
        JsonArray jobs = acc.fetchData(storage, collection, null, filter, null, null, null, null, null, Json.createObjectBuilder());
        JsonArray edges = acc.fetchData(storage, collection + "_edges", null, jobid == null ? null : "post_job_id,eq," + jobid, null, null, null, null, null, Json.createObjectBuilder());
        JsonArrayBuilder effects = Json.createArrayBuilder();
        for (JsonObject job : jobs.getValuesAs(JsonObject.class)) {
            JsonObjectBuilder entry = Json.createObjectBuilder()
                    .add("id", job.get("id"))
                    .add("name", job.getOrDefault("name", JsonValue.NULL))
                    .add("action", job.getOrDefault("action", JsonValue.NULL));
            Action action = getJobAction(job);
            JsonArray params = acc.fetchData(storage, collection + "_params", null, "datajob_id,eq," + job.getInt("id"), null, null, null, null, null, Json.createObjectBuilder());
            JsonObjectBuilder paramErrors = Json.createObjectBuilder();
            JsonObject paramobj = loadJobParams(params, paramErrors);
            if (action == null) {
                entry.add("error", "There is no action with name >" + job.getString("action", "") + "< implemented.");
            } else if (paramobj == null) {
                entry.add("error", "Job is misconfigured: at least one parameter could not be loaded.");
                paramErrors.build().forEach(entry::add);
            } else {
                JsonArray jobEffects = action.getEffects(paramobj, job);
                entry.add("effects", jobEffects);
                entry.add("isolatedtables", job.getBoolean("isolatedtables", false));
                entry.add("relativepaths", job.getBoolean("relativepaths", false));
                boolean breaking = jobEffects.getValuesAs(JsonObject.class).stream()
                        .anyMatch(e -> e.getBoolean("breaking", false));
                entry.add("breaking", breaking);
                Boolean reusableFlag = ResultReusePolicy.flag(job, "reusable");
                if (reusableFlag != null) {
                    entry.add("reusable", reusableFlag);
                    entry.add("reusableSource", "explicit");
                } else {
                    String blockReason = ResultReusePolicy.deriveReuseBlockReason(job, paramobj);
                    entry.add("reusable", blockReason == null);
                    entry.add("reusableSource", "derived");
                    if (blockReason != null) {
                        entry.add("reusableReason", blockReason);
                    }
                }
                JsonArray retries = retryingEdges(edges, job.getJsonNumber("id").longValue());
                entry.add("retries", retries);
                boolean irreversible = jobEffects.getValuesAs(JsonObject.class).stream().anyMatch(e -> "irreversible".equals(e.getString("category")));
                if (!retries.isEmpty() && irreversible) {
                    entry.add("warning", "Retried after a failure: its irreversible effects may happen twice.");
                }
            }
            effects.add(entry);
        }
        return effects.build();
    }

    private static JsonArray retryingEdges(JsonArray edges, long jobid) {
        JsonArrayBuilder retrying = Json.createArrayBuilder();
        for (JsonObject edge : edges.getValuesAs(JsonObject.class)) {
            JsonNumber post = edge.getJsonNumber("post_job_id");
            if (post != null && post.longValue() == jobid && edge.getInt("maxretries", 0) > 0) {
                retrying.add(Json.createObjectBuilder()
                        .add("edge", edge.getOrDefault("id", JsonValue.NULL))
                        .add("pre_job_id", edge.getOrDefault("pre_job_id", JsonValue.NULL))
                        .add("chainid", edge.getOrDefault("chainid", JsonValue.NULL))
                        .add("maxretries", edge.getInt("maxretries"))
                        .add("retrydelaysecs", edge.getInt("retrydelaysecs", 0)));
            }
        }
        return retrying.build();
    }

    private Action getJobAction(JsonObject job) {
        Action jobsaction;
        String actionname = job.getString("action", null);
        if (actionname == null) {
            return null;
        }
        switch (actionname) {
            case "CheckNet":
                jobsaction = new CheckNetAction();
                break;
            case "Mail":
                jobsaction = new MailAction();
                break;
            case "CommandExecution":
                jobsaction = new CommandExecutionAction();
                break;
            case "ReadData":
                jobsaction = new ReadDataAction();
                break;
            case "WriteData":
                jobsaction = new WriteDataAction();
                break;
            case "SendNotification":
                jobsaction = new SendNotificationAction();
                break;
            case "CheckEventTriggers":
                jobsaction = new CheckEventTriggers();
                break;
            case "CreateFlagFile":
                jobsaction = new CreateFlagFileAction();
                break;
            case "DeleteData":
                jobsaction = new DeleteDataAction();
                break;
            default:
                jobsaction = null;
        }
        return jobsaction;
    }

    /**
     * Loads the job parameters from the fetched datajobs_params records.
     *
     * @param jobparams Fetched parameter records
     * @param returnJson Builder for the job result; gets a "paramError" entry
     * for every parameter that could not be loaded
     * @return JsonObject with the loaded parameters, or null if at least one
     * parameter could not be loaded
     */
    private JsonObject loadJobParams(JsonArray jobparams, JsonObjectBuilder returnJson) {
        // Transform to object
        JsonObjectBuilder jobparamobjb = Json.createObjectBuilder();
        // Every parameter problem is collected in paramErrors (replay-fields.md
        // 6.1: a single paramError string was overwritten by each subsequent
        // problem, so only the last diagnostic survived). paramError keeps the
        // last message for backwards compatibility.
        JsonArrayBuilder paramErrors = Json.createArrayBuilder();
        boolean paramerror = false;
        for (int i = 0; i < jobparams.size(); i++) {
            JsonObject jobparam = jobparams.getJsonObject(i);
            try {
                String key = jobparam.getString("key");
                String valstr = jobparam.getString("value");
                String type = jobparam.getString("type", null);
                if (type == null) {
                    String msg = "Parameter type is missing for configuration entry >" + key + "< with value >" + valstr + "<. Please use string, email, url, int or float.";
                    paramErrors.add(msg);
                    returnJson.add("paramError", msg);
                    paramerror = true;
                    continue;
                }
                switch (type) {
                    case "string":
                    case "email":
                    case "url":
                        jobparamobjb.add(key, valstr);
                        break;
                    case "int":
                        jobparamobjb.add(key, Integer.parseInt(valstr));
                        break;
                    case "float":
                        jobparamobjb.add(key, Float.parseFloat(valstr));
                        break;
                    default:
                        String msg = "Parameter type >" + type + "< for configuration entry >" + key + "< with value >" + valstr + "< is not known. Please use string, email, url, int or float.";
                        paramErrors.add(msg);
                        returnJson.add("paramError", msg);
                        paramerror = true;
                }
            } catch (RuntimeException ex) {
                // A single malformed parameter must not abort loading the remaining parameters
                String msg = "Could not load parameter >" + jobparam.getString("key", "unknown") + "<: " + ex.getClass().getSimpleName() + ": " + JSONFormatter.escapeForJson(ex.getLocalizedMessage());
                paramErrors.add(msg);
                returnJson.add("paramError", msg);
                paramerror = true;
            }
        }
        if (paramerror) {
            returnJson.add("paramErrors", paramErrors);
            return null;
        }
        return jobparamobjb.build();
    }

    /**
     * Executes the action asynchronously, writes the run log with the full
     * run bookkeeping and continues the chain with run lineage.
     */
    private void runJobAsync(Action jobsaction, String smartdataurl, String collection, String storage, JsonObject job, long jobid, LocalDateTime stop, JsonObject params, JsonObject preJobInfo, RunRecord run, Schedule schedule) {
        JobKey jobCode = new JobKey(smartdataurl, collection, storage, jobid);
        synchronized (pipelineLock) {
            if (schedule.mode == JobMode.PIPELINE && run.getChainRun().hasReachedRequestedStop()) {
                run.setRunstate("stopped");
                cancelSchedule(jobCode, schedule, false);
                return;
            }
            if (!schedule.begin()) {
                run.close();
                return;
            }
        }
        Logger.startProcess(jobid + " (" + job.getString("name", "") + "):" + Instant.now().toString());
        Logger.log("Now running runnableTask for job >" + jobid + "<");

        // Each execution gets its own runid. A root tick starts a new chain run,
        // a successor keeps its lineage (a repeating one gets a new runid per tick).
        final RunRecord currun;
        if (run != null && !schedule.repeating) {
            currun = run;
        } else if (run != null && run.getParentrunid() != null) {
            currun = run.nextRun();
        } else {
            currun = new ChainRun(run != null ? run.getChainid() : null,
                    run != null ? run.getChainRun().getOutputFolder() : null).newRootRun(jobid);
            if (run != null) {
                currun.setInput(run.getInput());
                currun.setInputhash(run.getInputhash());
                currun.setAttempt(run.getAttempt());
                currun.setRelativePaths(run.isRelativePaths());
                currun.setIsolatedTables(run.isIsolatedTables());
            }
        }
        schedule.current = currun;
        boolean handedOver = false;

        try {
            // Stop time check
            if (stop != null && LocalDateTime.now().isAfter(stop)) {
                Logger.log("Job >" + jobid + "< stopped because stop-time reached.");
                this.stopJob(smartdataurl, collection, storage, jobid, currun);
                return;
            }

            // A deactivated job ends its timer with one skipped run.
            if (schedule.mode != JobMode.ONCE && !this.isActive(smartdataurl, collection, storage, jobid)) {
                currun.setRunstate("skipped");
                JsonObject skipped = Json.createObjectBuilder().add("state", "skipped")
                        .add("statemsg", "Job >" + jobid + "< was deactivated, its timer ends.").build();
                saveResultLog(smartdataurl, collection, storage, skipped, currun, false, false);
                schedule.stop(false);
                return;
            }

            currun.setRunstate("running");
            long startTime = System.currentTimeMillis();
            JsonObject result;
            JobTransaction tx = JobTransaction.begin();
            try {
                if (currun.isRelativePaths()) {
                    Path stageDir = currun.getChainRun().prepareStageDir(currun);
                    currun.setStagingDir(stageDir);
                    JobTransaction.onRollback(() -> ChainRun.deleteRecursively(stageDir));
                }
                jobsaction.setRun(currun);
                result = jobsaction.call();
            } catch (Exception actionEx) {
                // The action threw instead of returning a result object.
                // Classify as error run with full info in the result.
                result = Json.createObjectBuilder()
                        .add("state", "error")
                        .add("error", actionEx.getClass().getSimpleName() + " occured: " + JSONFormatter.escapeForJson(actionEx.getLocalizedMessage()))
                        .build();
            }
            boolean actionOk = !RunOutcome.from(result).isError();
            String txError = tx.end(actionOk);
            if (txError != null) {
                result = Json.createObjectBuilder(result).add("state", "failed").add("statemsg", txError).build();
            } else if (actionOk && currun.getStagingDir() != null) {
                currun.getChainRun().recordCommittedStageDir(currun.getStagingDir());
            }
            currun.setDurationms(System.currentTimeMillis() - startTime);

            JsonObjectBuilder innerJobinfo = Json.createObjectBuilder();
            job.forEach(innerJobinfo::add);
            innerJobinfo.add("params", params);
            innerJobinfo.add("result", result);

            RunOutcome outcome = RunOutcome.from(result);
            String statemsg = result.getString("statemsg", null);
            boolean haserror = outcome.isError();
            boolean wastimeout = outcome == RunOutcome.TIMEOUT;

            currun.setRunstate(outcome.value());
            currun.setErrorclass(this.deriveErrorclass(statemsg, result, haserror));
            JsonObject innerJobinfoBuilt = innerJobinfo.build();

            // Materialise the result validity deadline from the jobs TTL policy
            // (replay-fields.md 9.4): resultvaliduntil = now + resultttlsecs.
            // The job row is already at hand (captured with the runnable), no
            // second fetch needed. TTL 0 = never reuse, -1 = forever: only a
            // positive ttl gets an expiry.
            try {
                int ttl = job.getInt("resultttlsecs", 0);
                if (ttl > 0) {
                    currun.setResultvaliduntil(OffsetDateTime.now(ZoneOffset.UTC).plusSeconds(ttl));
                }
            } catch (RuntimeException ttlex) {
                // TTL is an optional policy; a malformed value must not fail the run
                Logger.log("Could not apply result TTL for job >" + jobid + "<: " + ttlex.getLocalizedMessage());
            }

            boolean stoppedMeanwhile;
            synchronized (pipelineLock) {
                schedule.actionFinished = true;
                stoppedMeanwhile = schedule.stopped;
            }
            if (stoppedMeanwhile) {
                // A stop is no failure: keep the result, but replay must not resume it.
                currun.setRunstate("stopped");
                currun.setErrorclass(null);
                currun.setResultvaliduntil(null);
                haserror = false;
                wastimeout = false;
            }
            boolean retry = haserror && schedule.mode == JobMode.PIPELINE && currun.canRetry()
                    && !NOT_RETRYABLE.contains(Objects.toString(currun.getErrorclass(), "")) && !currun.getChainRun().isStopped();
            if (retry) {
                currun.setRunstate("retried");
            } else if (haserror) {
                currun.getChainRun().markFailed();
            }
            saveResultLog(smartdataurl, collection, storage, result, currun, haserror, wastimeout);
            if (stoppedMeanwhile) {
                Logger.log("Job >" + jobid + "< was stopped, chained jobs are not started.");
                return;
            }
            if (retry) {
                RunRecord next = currun.retryRun();
                Logger.log("Job >" + jobid + "< failed, retry " + next.getRetry() + " of " + next.getMaxretries()
                        + " starts in " + next.getRetrydelaysecs() + " seconds.");
                CompletableFuture.runAsync(() -> {
                    try {
                        this.executeJob(smartdataurl, collection, storage, job, new SmartDataAccessor(smartdataurl), preJobInfo, next, JobMode.PIPELINE);
                    } catch (RuntimeException e) {
                        Logger.log("Could not retry job >" + jobid + "<: " + e.getLocalizedMessage());
                        next.close();
                    }
                });
                return;
            }
            final RunRecord chainParentRun = currun;
            handedOver = true;
            CompletableFuture.runAsync(() -> {
                try {
                    this.startJobChain(smartdataurl, collection, storage, innerJobinfoBuilt, chainParentRun);
                } catch (Exception e) {
                    Logger.log("Error while starting jobChain for job >" + jobid + "<: " + e.getLocalizedMessage());
                    e.printStackTrace();
                } finally {
                    // Closed after its successors are opened, so the chain run is not done in between.
                    chainParentRun.close();
                }
            });
        } catch (Exception e) {
            JsonObjectBuilder result = Json.createObjectBuilder();
            result.add("state", "error");
            result.add("error", e.getClass().getSimpleName() + " occured: " + JSONFormatter.escapeForJson(e.getLocalizedMessage()));
            currun.setRunstate("error");
            currun.setErrorclass("internal");
            currun.getChainRun().markFailed();
            // saveResultLog can itself throw (DB hiccup). Logging that must
            // not kill the repeating schedule (replay-fields.md 6.5): catch
            // here instead of rethrowing into the scheduled task.
            try {
                saveResultLog(smartdataurl, collection, storage, result.build(), currun, true, false);
            } catch (JobRunnerException ex) {
                Logger.log("Execution was done. But result could not be saved: " + ex.getLocalizedMessage());
            }
            Logger.log("Error occured while executing job >" + jobid + "<: " + e.getLocalizedMessage());
            e.printStackTrace();
        } finally {
            if (!handedOver) {
                currun.close();
            }
            synchronized (pipelineLock) {
                schedule.running = false;
                if (!schedule.repeating || schedule.stopped) {
                    forgetSchedule(jobCode, schedule);
                }
            }
            Logger.endProcess();
        }
    }

    private static Long chainidOf(JsonObject edge) {
        return edge.get("chainid") instanceof JsonNumber id ? id.longValue() : null;
    }

    /** Prepares the legacy pipeline schema and converts linear chains without scheduling jobs. */
    public synchronized JsonObject migrateLegacyPipelines(String smartdataurl, String schemaSql, JsonObject expected)
            throws SmartDataAccessorException {
        String storage = "smartmonitoring";
        String collection = "datajobs";
        SmartDataAccessor acc = new SmartDataAccessor(smartdataurl);
        JobTransaction transaction = JobTransaction.begin();
        try {
            JsonObject schema = acc.prepareLegacyPipelineSchema(schemaSql);
            acc.lockPipelineMigration(storage, collection);
            LegacyMigration migration = planLegacyPipelines(acc, storage, collection);
            JsonObject plan = migration.preview(schema.getBoolean("needed"));
            if (schema.containsKey("edgeRecovery")) {
                plan = Json.createObjectBuilder(plan).add("edgeRecovery", schema.get("edgeRecovery")).build();
            }
            if (expected != null && !plan.equals(expected)) {
                throw new IllegalStateException("Die Daten haben sich geändert. Bitte die Vorschau neu laden.");
            }
            if (expected != null) {
                applyLegacyPipelines(acc, storage, collection, migration);
            }
            finishLegacyMigration(transaction, expected != null);
            return plan;
        } finally {
            transaction.end(false);
        }
    }

    /** Converts legacy linear chains and returns the jobs scheduled by pipeline timers. */
    private Set<Long> assignChainIds(SmartDataAccessor acc, String storage, String collection) throws SmartDataAccessorException {
        JobTransaction transaction = JobTransaction.begin();
        try {
            acc.lockPipelineMigration(storage, collection);
            LegacyMigration migration = planLegacyPipelines(acc, storage, collection);
            for (JsonValue edges : migration.unassigned()) {
                Logger.log("Could not migrate edges " + edges + ": expected one linear chain with at most one legacy chain ID.");
            }
            applyLegacyPipelines(acc, storage, collection, migration);
            finishLegacyMigration(transaction, true);
            return migration.timedStarts();
        } finally {
            transaction.end(false);
        }
    }

    private static void finishLegacyMigration(JobTransaction transaction, boolean commit)
            throws SmartDataAccessorException {
        String error = transaction.end(commit);
        if (error != null) {
            throw new SmartDataAccessorException(error);
        }
    }

    private record LegacyPipeline(JsonObject settings, List<String> edges) {}

    private record LegacyMigration(List<LegacyPipeline> pipelines, Set<Long> timedStarts,
            JsonArray unassigned, long maxId) {

        JsonObject preview(boolean schemaNeeded) {
            JsonArrayBuilder rows = Json.createArrayBuilder();
            for (LegacyPipeline pipeline : pipelines) {
                JsonObject settings = pipeline.settings();
                JsonArrayBuilder edges = Json.createArrayBuilder();
                pipeline.edges().forEach(edges::add);
                rows.add(Json.createObjectBuilder(settings)
                        .add("id", settings.get("id").toString())
                        .add("startjob_id", settings.get("startjob_id").toString())
                        .add("edges", edges));
            }
            return Json.createObjectBuilder().add("schemaNeeded", schemaNeeded)
                    .add("pipelines", rows).add("unassigned", unassigned).build();
        }
    }

    private LegacyMigration planLegacyPipelines(SmartDataAccessor acc, String storage, String collection)
            throws SmartDataAccessorException {
        String edgeTable = collection + "_edges";
        String pipelineTable = collection + "_pipelines";
        List<JsonObject> edges = acc.fetchData(storage, edgeTable, null, null, null, null, null, "id,ASC", null,
                Json.createObjectBuilder()).getValuesAs(JsonObject.class);
        Set<Long> pipelineIds = new HashSet<>();
        Set<Long> timedStarts = new HashSet<>();
        long maxId = 0;
        for (JsonObject pipeline : acc.fetchData(storage, pipelineTable, null, null, null, null, null, null, null,
                Json.createObjectBuilder()).getValuesAs(JsonObject.class)) {
            long id = pipeline.getJsonNumber("id").longValue();
            pipelineIds.add(id);
            maxId = Math.max(maxId, id);
            if (pipeline.getBoolean("timerenabled", false)) {
                timedStarts.add(pipeline.getJsonNumber("startjob_id").longValue());
            }
        }

        Map<Long, Long> parent = new HashMap<>();
        Map<Long, Long> legacyMembers = new HashMap<>();
        List<JsonObject> legacyEdges = new ArrayList<>();
        for (JsonObject edge : edges) {
            Long id = chainidOf(edge);
            if (id != null && pipelineIds.contains(id)) {
                continue;
            }
            long pre = edge.getJsonNumber("pre_job_id").longValue();
            long post = edge.getJsonNumber("post_job_id").longValue();
            parent.put(find(parent, pre), find(parent, post));
            if (id != null) {
                maxId = Math.max(maxId, id);
                Long previous = legacyMembers.putIfAbsent(id, pre);
                if (previous != null) {
                    parent.put(find(parent, previous), find(parent, pre));
                }
            }
            legacyEdges.add(edge);
        }

        Map<Long, List<JsonObject>> chains = new LinkedHashMap<>();
        for (JsonObject edge : legacyEdges) {
            long pre = edge.getJsonNumber("pre_job_id").longValue();
            chains.computeIfAbsent(find(parent, pre), key -> new ArrayList<>()).add(edge);
        }

        List<LegacyPipeline> planned = new ArrayList<>();
        JsonArrayBuilder unassigned = Json.createArrayBuilder();
        for (List<JsonObject> chain : chains.values()) {
            List<String> edgeIds = chain.stream().map(edge -> edge.get("id").toString()).toList();
            Set<Long> predecessors = new HashSet<>();
            Set<Long> successors = new HashSet<>();
            Set<Long> legacyIds = new HashSet<>();
            for (JsonObject edge : chain) {
                predecessors.add(edge.getJsonNumber("pre_job_id").longValue());
                successors.add(edge.getJsonNumber("post_job_id").longValue());
                Long id = chainidOf(edge);
                if (id != null) {
                    legacyIds.add(id);
                }
            }

            Set<Long> starts = new HashSet<>(predecessors);
            starts.removeAll(successors);
            if (predecessors.size() != chain.size() || successors.size() != chain.size()
                    || starts.size() != 1 || legacyIds.size() > 1 || !followsWholeChain(chain, starts.iterator().next())) {
                JsonArrayBuilder blocked = Json.createArrayBuilder();
                edgeIds.forEach(blocked::add);
                unassigned.add(blocked);
                continue;
            }

            long startJobId = starts.iterator().next();
            JsonArray jobs = acc.fetchData(storage, collection, null, "id,eq," + startJobId, null, null, null, null, null,
                    Json.createObjectBuilder());
            if (jobs.isEmpty()) {
                throw new SmartDataAccessorException("Missing start job " + startJobId + " for legacy pipeline.");
            }
            JsonObject job = jobs.getJsonObject(0);
            if (legacyIds.isEmpty() && maxId == Long.MAX_VALUE) {
                throw new SmartDataAccessorException("No pipeline IDs remain for the legacy chain starting at " + startJobId + ".");
            }
            long id = legacyIds.isEmpty() ? ++maxId : legacyIds.iterator().next();
            boolean hasLegacyTimer = job.get("start") instanceof JsonString || job.getInt("repeatsecs", 0) > 0;
            boolean timerEnabled = hasLegacyTimer && job.getBoolean("active", false);
            JsonObjectBuilder pipeline = Json.createObjectBuilder().add("id", id).add("startjob_id", startJobId)
                    .add("name", job.getString("name", "Pipeline from job " + startJobId))
                    .add("timerenabled", timerEnabled);
            copyPipelineField(job, "priority", pipeline, "priority");
            copyPipelineField(job, "start", pipeline, "timerstart");
            copyPipelineField(job, "stop", pipeline, "timerstop");
            copyPipelineField(job, "repeatsecs", pipeline, "timerrepeatsecs");

            planned.add(new LegacyPipeline(pipeline.build(), edgeIds));
            if (timerEnabled) {
                timedStarts.add(startJobId);
            }
        }
        return new LegacyMigration(planned, timedStarts, unassigned.build(), maxId);
    }

    private void applyLegacyPipelines(SmartDataAccessor acc, String storage, String collection,
            LegacyMigration migration) throws SmartDataAccessorException {
        String pipelineTable = collection + "_pipelines";
        String edgeTable = collection + "_edges";
        for (LegacyPipeline pipeline : migration.pipelines()) {
            acc.saveData(storage, pipelineTable, pipeline.settings(), Json.createObjectBuilder());
            for (String id : pipeline.edges()) {
                acc.updateData(edgeTable, storage, Json.createObjectBuilder()
                        .add("id", Long.parseLong(id)).add("chainid", pipeline.settings().get("id")).build());
            }
        }
        if (!migration.pipelines().isEmpty()) {
            acc.advancePipelineSequence(storage, pipelineTable, migration.maxId());
        }
    }

    private static boolean followsWholeChain(List<JsonObject> chain, long start) {
        Map<Long, Long> next = new HashMap<>();
        for (JsonObject edge : chain) {
            next.put(edge.getJsonNumber("pre_job_id").longValue(), edge.getJsonNumber("post_job_id").longValue());
        }
        Long job = start;
        while (job != null) {
            job = next.remove(job);
        }
        return next.isEmpty();
    }

    private static void copyPipelineField(JsonObject job, String field, JsonObjectBuilder pipeline, String target) {
        JsonValue value = job.get(field);
        if (value != null && value != JsonValue.NULL) {
            pipeline.add(target, value);
        }
    }

    private static long find(Map<Long, Long> parent, long job) {
        long root = job;
        while (parent.containsKey(root) && parent.get(root) != root) {
            root = parent.get(root);
        }
        while (job != root) {
            job = parent.put(job, root);
        }
        return root;
    }

    /** Compares the text column checkvalue by the JSON type of the result value. */
    static boolean matchesCheckValue(JsonValue actual, String expected) {
        if (actual == null || expected == null) {
            return false;
        }
        if (actual instanceof JsonString str) {
            return str.getString().equals(expected);
        }
        try (JsonReader reader = Json.createReader(new StringReader(expected))) {
            JsonValue value = reader.readValue();
            if (actual instanceof JsonNumber a && value instanceof JsonNumber b) {
                return a.bigDecimalValue().compareTo(b.bigDecimalValue()) == 0;
            }
            return actual.equals(value);
        } catch (JsonException ex) {
            return false;
        }
    }

    /**
     * Derives the coarse failure taxonomy (replay-fields.md 3.2):
     * network|http_4xx|http_5xx|timeout|exec|misconfigured|dependency|internal
     *
     * Only meaningful for failed runs; returns null for successful runs
     * (the column stays empty).
     */
    private String deriveErrorclass(String statemsg, JsonObject result, boolean haserror) {
        if (!haserror) {
            return null;
        }
        // CheckNet reports the status under recivedStatusCode; the network
        // actions ReadData/WriteData use httpStatus.
        int httpStatus = -1;
        if (result.containsKey("httpStatus")) {
            httpStatus = result.getJsonNumber("httpStatus").intValue();
        } else if (result.containsKey("recivedStatusCode")) {
            httpStatus = result.getJsonNumber("recivedStatusCode").intValue();
        }
        String msg = statemsg != null ? statemsg.toLowerCase() : "";
        if (msg.contains("timeout")) {
            return "timeout";
        }
        if (httpStatus >= 400 && httpStatus < 500) {
            return "http_4xx";
        }
        if (httpStatus >= 500) {
            return "http_5xx";
        }
        if (msg.contains("dns") || msg.contains("connect") || msg.contains("unreachable") || msg.contains("unknownhost")) {
            return "network";
        }
        if (msg.contains("exit code") || msg.contains("exited with code") || msg.contains("no such file") || msg.contains("cannot run program")) {
            return "exec";
        }
        if (msg.contains("parameter") || msg.contains("misconfigur") || msg.contains("missing") || msg.contains("could not parse")) {
            return "misconfigured";
        }
        if (result.containsKey("exitcode") && result.getInt("exitcode", 0) != 0) {
            return "exec";
        }
        return "internal";
    }
}
