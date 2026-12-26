package de.smartdata.jobs.rest;

import de.fhbielefeld.scl.rest.util.ResponseObjectBuilder;
import de.fhbielefeld.smartuser.annotations.SmartUserAuth;
import de.smartdata.jobs.actions.ActionDocumentation;
import de.smartdata.jobs.data.DatajobsKeyMigration;
import de.smartdata.jobs.threads.JobRunner;
import de.smartdata.jobs.threads.JobRunnerException;
import de.smart.dataaccessor.SmartDataAccessor;
import de.smart.dataaccessor.SmartDataAccessorException;
import jakarta.json.Json;
import jakarta.json.JsonArray;
import jakarta.json.JsonObject;
import jakarta.json.JsonObjectBuilder;
import jakarta.json.JsonString;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import java.time.format.DateTimeParseException;
import org.eclipse.microprofile.openapi.annotations.Operation;
import org.eclipse.microprofile.openapi.annotations.media.Content;
import org.eclipse.microprofile.openapi.annotations.parameters.Parameter;
import org.eclipse.microprofile.openapi.annotations.responses.APIResponse;
import java.util.NoSuchElementException;
import java.util.UUID;

@Path("/jobexecution")
public class JobExecutionResource {

    private JobRunner jobrunner;

    public JobExecutionResource() {
        this.jobrunner = JobRunner.getInstance();
    }

    @GET
    @Path("/getActionsDescription")
    @Produces(MediaType.APPLICATION_JSON)
    @Operation(summary = "getActionsDescription",
            description = "Get the documentation for all available actions and their configuration possibilities. Note: Actual configuration can be accessed over SmartData default methods.")
    @APIResponse(
            responseCode = "200",
            description = "Action documentation",
            content = @Content(
                    mediaType = "application/json",
                    example = "{\"actions\" : [{\"name\" :  \"MailAction\", \"description\" : \"Does...\"}]}"
            ))
    @APIResponse(
            responseCode = "500",
            description = "Error mesage",
            content = @Content(mediaType = "application/json",
                    example = "{\"errors\" : [ \" Could not get documentation: Because of ... \"]}"))
    public Response getActionsDescription() {
        ResponseObjectBuilder rob = new ResponseObjectBuilder();
        ActionDocumentation ad = new ActionDocumentation();
        rob.add(ad.getDocumentation());
        rob.setStatus(Response.Status.OK);
        return rob.toResponse();
    }

    @GET
    @Path("/replay")
    @Produces(MediaType.APPLICATION_JSON)
    @Operation(summary = "replay (dry run)",
            description = "Returns a read-only replay plan. Each successor reports whether it can use a saved "
            + "predecessor result, including its source run and payload. Expired results move the effective "
            + "start back to the earliest required predecessor.")
    @APIResponse(
            responseCode = "200",
            description = "Replay plan for the chain run",
            content = @Content(
                    mediaType = "application/json",
                    example = "{\"plan\": {\"chainrunid\": \"…\", \"resumePointRunId\": \"…\", \"plan\": [{\"runid\": \"…\", \"step\": 1, \"action\": \"re-execute\"}]}"
            ))
    @APIResponse(
            responseCode = "400",
            description = "Invalid uuid or missing parameter",
            content = @Content(mediaType = "application/json",
                    example = "{\"errors\": [\"Parameter chainrunid is missing.\"]}"))
    @APIResponse(
            responseCode = "500",
            description = "Error message",
            content = @Content(mediaType = "application/json",
                    example = "{\"errors\": [\"Could not build replay plan: Because of …\"]}"))
    public Response replay(
            @Parameter(description = "URL to smartdata instance") @QueryParam("smartdataurl") String smartdataurl,
            @Parameter(description = "Collection name where tasks are defined") @QueryParam("collection") String collection,
            @Parameter(description = "Storage name where tasks are defined") @QueryParam("storage") String storage,
            @Parameter(description = "Chain run to build the replay plan for (uuid)", required = true) @QueryParam("chainrunid") String chainrunid,
            @Parameter(description = "Optional run id (uuid) to resume from; default: first run not finished/replayed") @QueryParam("fromrunid") String fromrunid,
            @Parameter(description = "Currently only dry run (true) is supported; the parameter exists so the API shape matches the planned execute mode", example = "true") @QueryParam("dryrun") String dryrun) {
        ResponseObjectBuilder rob = new ResponseObjectBuilder();
        if (dryrun != null && !"true".equalsIgnoreCase(dryrun)) {
            rob.setStatus(Response.Status.BAD_REQUEST);
            rob.addErrorMessage("Only dryrun=true is supported.");
            return rob.toResponse();
        }
        if (chainrunid == null || chainrunid.isBlank()) {
            rob.setStatus(Response.Status.BAD_REQUEST);
            rob.addErrorMessage("Parameter chainrunid is missing.");
            return rob.toResponse();
        }
        if (smartdataurl == null) {
            smartdataurl = "http://localhost:8080/SmartData";
        }
        if (smartdataurl.startsWith("/")) {
            smartdataurl = "http://localhost:8080" + smartdataurl;
        }
        if (collection == null) {
            collection = "datajobs";
        }
        if (storage == null) {
            storage = "public";
        }
        java.util.UUID chainrunUuid;
        java.util.UUID fromrunUuid = null;
        try {
            chainrunUuid = java.util.UUID.fromString(chainrunid.trim());
            if (fromrunid != null && !fromrunid.isBlank()) {
                fromrunUuid = java.util.UUID.fromString(fromrunid.trim());
            }
        } catch (IllegalArgumentException iex) {
            rob.setStatus(Response.Status.BAD_REQUEST);
            rob.addErrorMessage("Parameter is not a valid uuid: " + iex.getMessage());
            return rob.toResponse();
        }
        try {
            rob.add("plan", jobrunner.replayPlan(smartdataurl, collection, storage, chainrunUuid, fromrunUuid));
            rob.setStatus(Response.Status.OK);
        } catch (IllegalArgumentException ex) {
            rob.addErrorMessage(ex.getMessage());
            rob.setStatus(Response.Status.BAD_REQUEST);
        } catch (JobRunnerException jrex) {
            rob.addException(jrex);
            rob.setStatus(Response.Status.INTERNAL_SERVER_ERROR);
        }
        return rob.toResponse();
    }

    @GET
    @Path("/cronMigration")
    @SmartUserAuth
    @Produces(MediaType.APPLICATION_JSON)
    public Response previewCronMigration(@QueryParam("target") String target) {
        return cronMigration(target, null);
    }

    @POST
    @Path("/cronMigration")
    @SmartUserAuth
    @Consumes(MediaType.APPLICATION_JSON)
    @Produces(MediaType.APPLICATION_JSON)
    public Response applyCronMigration(@QueryParam("target") String target, JsonObject plan) {
        if (plan == null || !(plan.get("anchor") instanceof JsonString)) {
            return migrationError(Response.Status.BAD_REQUEST, "Bitte zuerst die Migrationsvorschau laden.");
        }
        return cronMigration(target, plan);
    }

    private Response cronMigration(String target, JsonObject plan) {
        if (target == null || !target.matches("[A-Za-z0-9_-]+")) {
            return migrationError(Response.Status.BAD_REQUEST, "Ungültiges SmartData-Ziel.");
        }
        try {
            return Response.ok(jobrunner.migrateCronTimers("/" + target, plan))
                    .header("Cache-Control", "no-store").build();
        } catch (DateTimeParseException ex) {
            return migrationError(Response.Status.BAD_REQUEST, "Ungültiger Zeitpunkt. Bitte die Vorschau neu laden.");
        } catch (IllegalStateException ex) {
            return migrationError(Response.Status.CONFLICT, ex.getMessage());
        } catch (de.smartdata.jobs.data.SmartDataAccessorException ex) {
            return migrationError(Response.Status.INTERNAL_SERVER_ERROR, ex.getMessage());
        }
    }

    private static Response migrationError(Response.Status status, String message) {
        return Response.status(status).entity(Json.createObjectBuilder().add("error", message).build()).build();
    }

    @GET
    @Path("/datajobsKey")
    @SmartUserAuth
    @Produces(MediaType.APPLICATION_JSON)
    public Response previewDatajobsKey(@QueryParam("target") String target) {
        return referenceKey(DatajobsKeyMigration.JOBS, target, null);
    }

    @POST
    @Path("/datajobsKey")
    @SmartUserAuth
    @Consumes(MediaType.APPLICATION_JSON)
    @Produces(MediaType.APPLICATION_JSON)
    public Response applyDatajobsKey(@QueryParam("target") String target, JsonObject plan) {
        if (plan == null) {
            return migrationError(Response.Status.BAD_REQUEST, "Bitte zuerst die Vorschau laden.");
        }
        return referenceKey(DatajobsKeyMigration.JOBS, target, plan);
    }

    @GET
    @Path("/observedObjectKey")
    @SmartUserAuth
    @Produces(MediaType.APPLICATION_JSON)
    public Response previewObservedObjectKey(@QueryParam("target") String target) {
        return referenceKey(DatajobsKeyMigration.OBJECTS, target, null);
    }

    @POST
    @Path("/observedObjectKey")
    @SmartUserAuth
    @Consumes(MediaType.APPLICATION_JSON)
    @Produces(MediaType.APPLICATION_JSON)
    public Response applyObservedObjectKey(@QueryParam("target") String target, JsonObject plan) {
        if (plan == null) {
            return migrationError(Response.Status.BAD_REQUEST, "Bitte zuerst die Vorschau laden.");
        }
        return referenceKey(DatajobsKeyMigration.OBJECTS, target, plan);
    }

    private Response referenceKey(DatajobsKeyMigration migration, String target, JsonObject plan) {
        if (target == null || !target.matches("SmartData[A-Za-z0-9_-]*")) {
            return migrationError(Response.Status.BAD_REQUEST, "Ungültiges SmartData-Ziel.");
        }
        try {
            return Response.ok(migration.run(target, plan))
                    .header("Cache-Control", "no-store").build();
        } catch (IllegalStateException ex) {
            return migrationError(Response.Status.CONFLICT, ex.getMessage());
        } catch (java.sql.SQLException ex) {
            if ("55P03".equals(ex.getSQLState())) {
                return migrationError(Response.Status.CONFLICT, "Die Tabelle wird verwendet. Bitte später erneut prüfen.");
            }
            return migrationError(Response.Status.INTERNAL_SERVER_ERROR, ex.getMessage());
        }
    }

    @GET
    @Path("/objectLinks")
    @SmartUserAuth
    @Produces(MediaType.APPLICATION_JSON)
    public Response previewObjectLinks(@QueryParam("target") String target) {
        return objectLinks(target, null);
    }

    @POST
    @Path("/objectLinks")
    @SmartUserAuth
    @Consumes(MediaType.APPLICATION_JSON)
    @Produces(MediaType.APPLICATION_JSON)
    public Response applyObjectLinks(@QueryParam("target") String target, JsonObject plan) {
        if (plan == null || !(plan.get("links") instanceof JsonArray)) {
            return migrationError(Response.Status.BAD_REQUEST, "Bitte zuerst die Vorschau laden.");
        }
        return objectLinks(target, plan);
    }

    private Response objectLinks(String target, JsonObject plan) {
        if (target == null || !target.matches("[A-Za-z0-9_-]+")) {
            return migrationError(Response.Status.BAD_REQUEST, "Ungültiges SmartData-Ziel.");
        }
        try {
            return Response.ok(jobrunner.migrateObjectLinks("/" + target, plan))
                    .header("Cache-Control", "no-store").build();
        } catch (IllegalStateException ex) {
            return migrationError(Response.Status.CONFLICT, ex.getMessage());
        } catch (de.smartdata.jobs.data.SmartDataAccessorException ex) {
            return migrationError(Response.Status.INTERNAL_SERVER_ERROR, ex.getMessage());
        }
    }

    @GET
    @Path("/startAll")
    @Produces(MediaType.APPLICATION_JSON)
    @Operation(summary = "startAll",
            description = "Creates the missing pipelines and schedules the timers of all pipelines. "
                    + "A timer fires by timercron between timerstart and timerstop, or once at timerstart without timercron. "
                    + "Jobs have no timers; a job runs by hand or as a step of a pipeline.")
    @APIResponse(
            responseCode = "200",
            description = "Pipeline timers scheduled",
            content = @Content(
                    mediaType = "application/json",
                    example = "{\"pipelines\" : [{\"id\" : 1, \"name\" : \"pipeline1\", \"state\" : \"scheduled\", \"nextexecution\" : \"2026-12-08T11:20+01:00\"}]}"
            ))
    @APIResponse(
            responseCode = "500",
            description = "Error mesage",
            content = @Content(mediaType = "application/json",
                    example = "{\"errors\" : [ \" Could not get jobs: Because of ... \"]}"))
    public Response startAll(
            @Parameter(description = "URL to smartdata instance") @QueryParam("smartdataurl") String smartdataurl,
            @Parameter(description = "Collection name where tasks are defined") @QueryParam("collection") String collection,
            @Parameter(description = "Storage name where tasks are defined") @QueryParam("storage") String storage) {

        ResponseObjectBuilder rob = new ResponseObjectBuilder();
        if (smartdataurl == null) {
            smartdataurl = "http://localhost:8080/SmartData";
        }
        if (smartdataurl.startsWith("/")) {
            smartdataurl = "http://localhost:8080" + smartdataurl;
        }
        if (collection == null) {
            collection = "datajobs";
        }
        if (storage == null) {
            storage = "public";
        }
        try {
            rob.add("pipelines", jobrunner.startAll(smartdataurl, collection, storage));
            rob.setStatus(Response.Status.OK);
        } catch (JobRunnerException jrex) {
            rob.addException(jrex);
            rob.setStatus(Response.Status.INTERNAL_SERVER_ERROR);
        }
        return rob.toResponse();
    }

    @GET
    @Path("/start")
    @Produces(MediaType.APPLICATION_JSON)
    @Operation(summary = "start one job",
            description = "Runs the active job with the given id once now.")
    @APIResponse(
            responseCode = "200",
            description = "Job started",
            content = @Content(
                    mediaType = "application/json",
                    example = "{\"jobs\" : [{\"id\" :  1, \"name\" : \"job1\"}]}"
            ))
    @APIResponse(
            responseCode = "500",
            description = "Error mesage",
            content = @Content(mediaType = "application/json",
                    example = "{\"errors\" : [ \" Could not get jobs: Because of ... \"]}"))
    public Response start(
            @Parameter(description = "URL to smartdata instance") @QueryParam("smartdataurl") String smartdataurl,
            @Parameter(description = "Collection name where tasks are defined") @QueryParam("collection") String collection,
            @Parameter(description = "Storage name where tasks are defined") @QueryParam("storage") String storage,
            @Parameter(description = "Jobs id") @QueryParam("id") Long id,
            @Parameter(description = "Jobs name") @QueryParam("name") String name) {
        ResponseObjectBuilder rob = new ResponseObjectBuilder();
        if (smartdataurl == null) {
            smartdataurl = "http://localhost:8080/SmartData";
        }
        if (smartdataurl.startsWith("/")) {
            smartdataurl = "http://localhost:8080" + smartdataurl;
        }
        if (collection == null) {
            collection = "datajobs";
        }
        if (storage == null) {
            storage = "public";
        }
        if (name != null) {
            try {
                Long foundId = getIdByName(smartdataurl, storage, collection, name);
                if (foundId != null) {
                    id = foundId;
                } else {
                    rob.setStatus(Response.Status.NOT_FOUND);
                    rob.addErrorMessage("No job found with name >" + name + "<.");
                    return rob.toResponseStream();
                }
            } catch (SmartDataAccessorException ex) {
                rob.setStatus(Response.Status.INTERNAL_SERVER_ERROR);
                rob.addErrorMessage("Error fetching job by name: " + ex.getMessage());
                return rob.toResponseStream();
            }
        }
        try {
            // Guard: refuse to start if already running - prevents parallel duplicate processes.
            if (jobrunner.jobIsRunning(smartdataurl, collection, storage, id)) {
                rob.setStatus(Response.Status.BAD_REQUEST);
                rob.addErrorMessage("Can't start job >" + id + "< because job is already running.");
                return rob.toResponseStream();
            }
            JsonArray jobsinfos = jobrunner.start(smartdataurl, collection, storage, id, null);
            rob.add("jobs", jobsinfos);
            rob.setStatus(Response.Status.OK);
        } catch (JobRunnerException jrex) {
            rob.addException(jrex);
            rob.setStatus(Response.Status.INTERNAL_SERVER_ERROR);
        }
        return rob.toResponseStream();
    }

    @GET
    @Path("/startPipeline")
    @Produces(MediaType.APPLICATION_JSON)
    @Operation(summary = "start one pipeline",
            description = "Starts the start job of the pipeline, its successors follow the pipeline's edges. "
                    + "Manual starts always run; timerenabled only switches the pipeline's timer. "
                    + "The returned chainrunid identifies the run in the log and for /replay. "
                    + "While an earlier run belongs to the same pipeline or shares a job, the run gets state waiting "
                    + "and starts once those runs (waitingfor) are done.")
    @APIResponse(responseCode = "200", description = "Pipeline started or waiting",
            content = @Content(mediaType = "application/json",
                    example = "{\"pipeline\": 1, \"chainrunid\": \"0b9c...\", \"state\": \"started\", \"jobs\": [{\"id\": 6, \"executionmode\": \"once\"}]}"))
    @APIResponse(responseCode = "400", description = "id missing")
    @APIResponse(responseCode = "404", description = "No pipeline with this id")
    @APIResponse(responseCode = "409", description = "The start job is inactive, nothing was started")
    @APIResponse(responseCode = "500", description = "Error message")
    public Response startPipeline(
            @Parameter(description = "URL to smartdata instance") @QueryParam("smartdataurl") String smartdataurl,
            @Parameter(description = "Collection name where tasks are defined") @QueryParam("collection") String collection,
            @Parameter(description = "Storage name where tasks are defined") @QueryParam("storage") String storage,
            @Parameter(description = "Pipeline id (datajobs_pipelines.id)", required = true) @QueryParam("id") Long id) {
        ResponseObjectBuilder rob = new ResponseObjectBuilder();
        if (id == null) {
            rob.setStatus(Response.Status.BAD_REQUEST);
            rob.addErrorMessage("Parameter id is required.");
            return rob.toResponseStream();
        }
        if (smartdataurl == null) {
            smartdataurl = "http://localhost:8080/SmartData";
        }
        if (smartdataurl.startsWith("/")) {
            smartdataurl = "http://localhost:8080" + smartdataurl;
        }
        if (collection == null) {
            collection = "datajobs";
        }
        if (storage == null) {
            storage = "public";
        }
        try {
            JsonObject run = jobrunner.startPipeline(smartdataurl, collection, storage, id);
            run.forEach(rob::add);
            rob.setStatus(Response.Status.OK);
        } catch (NoSuchElementException ex) {
            rob.setStatus(Response.Status.NOT_FOUND);
            rob.addErrorMessage(ex.getMessage());
        } catch (IllegalStateException ex) {
            rob.setStatus(Response.Status.CONFLICT);
            rob.addErrorMessage(ex.getMessage());
        } catch (JobRunnerException jrex) {
            rob.addException(jrex);
            rob.setStatus(Response.Status.INTERNAL_SERVER_ERROR);
        }
        return rob.toResponseStream();
    }

    @GET
    @Path("/stopPipeline")
    @Produces(MediaType.APPLICATION_JSON)
    @Operation(summary = "stop one pipeline",
            description = "Stops the timer and cancels waiting runs. Cancels current stoppable jobs immediately "
                    + "or stops the run before the next stoppable job. The state is stopping while a stop is pending.")
    @APIResponse(responseCode = "200", description = "Pipeline stop accepted",
            content = @Content(mediaType = "application/json",
                    example = "{\"pipeline\": 1, \"timer\": \"stopped\", \"cancelledruns\": [], \"stoppedjobs\": [7], \"state\": \"stopped\"}"))
    @APIResponse(responseCode = "400", description = "id missing")
    @APIResponse(responseCode = "404", description = "No pipeline with this id")
    @APIResponse(responseCode = "409", description = "The pipeline has no stoppable job")
    @APIResponse(responseCode = "500", description = "Error message")
    public Response stopPipeline(
            @Parameter(description = "URL to smartdata instance") @QueryParam("smartdataurl") String smartdataurl,
            @Parameter(description = "Collection name where tasks are defined") @QueryParam("collection") String collection,
            @Parameter(description = "Storage name where tasks are defined") @QueryParam("storage") String storage,
            @Parameter(description = "Pipeline id (datajobs_pipelines.id)", required = true) @QueryParam("id") Long id) {
        ResponseObjectBuilder rob = new ResponseObjectBuilder();
        if (id == null) {
            rob.setStatus(Response.Status.BAD_REQUEST);
            rob.addErrorMessage("Parameter id is required.");
            return rob.toResponseStream();
        }
        if (smartdataurl == null) {
            smartdataurl = "http://localhost:8080/SmartData";
        }
        if (smartdataurl.startsWith("/")) {
            smartdataurl = "http://localhost:8080" + smartdataurl;
        }
        if (collection == null) {
            collection = "datajobs";
        }
        if (storage == null) {
            storage = "public";
        }
        try {
            jobrunner.stopPipeline(smartdataurl, collection, storage, id).forEach(rob::add);
            rob.setStatus(Response.Status.OK);
        } catch (NoSuchElementException ex) {
            rob.setStatus(Response.Status.NOT_FOUND);
            rob.addErrorMessage(ex.getMessage());
        } catch (IllegalStateException ex) {
            rob.setStatus(Response.Status.CONFLICT);
            rob.addErrorMessage(ex.getMessage());
        } catch (JobRunnerException jrex) {
            rob.addException(jrex);
            rob.setStatus(Response.Status.INTERNAL_SERVER_ERROR);
        }
        return rob.toResponseStream();
    }

    @GET
    @Path("/stop")
    @Produces(MediaType.APPLICATION_JSON)
    @Operation(summary = "stop one job",
            description = "Stops one running job.")
    @APIResponse(responseCode = "200", description = "Job stopped")
    @APIResponse(responseCode = "409", description = "The job is not stoppable")
    @APIResponse(
            responseCode = "400",
            description = "Job is not running",
            content = @Content(mediaType = "application/json",
                    example = "{\"errors\" : [ \" Job is not running \"]}"))
    @APIResponse(
            responseCode = "500",
            description = "Error mesage",
            content = @Content(mediaType = "application/json",
                    example = "{\"errors\" : [ \" Could not stop jobs: Because of ... \"]}"))
    public Response stop(
            @Parameter(description = "URL to smartdata instance") @QueryParam("smartdataurl") String smartdataurl,
            @Parameter(description = "Collection name where tasks are defined") @QueryParam("collection") String collection,
            @Parameter(description = "Storage name where tasks are defined") @QueryParam("storage") String storage,
            @Parameter(description = "Jobs id") @QueryParam("id") Long id,
            @Parameter(description = "Jobs name") @QueryParam("name") String name) {
        ResponseObjectBuilder rob = new ResponseObjectBuilder();
        if (smartdataurl == null) {
            smartdataurl = "http://localhost:8080/SmartData";
        }
        if (smartdataurl.startsWith("/")) {
            smartdataurl = "http://localhost:8080" + smartdataurl;
        }
        if (collection == null) {
            collection = "datajobs";
        }
        if (storage == null) {
            storage = "public";
        }
        if (name != null) {
            try {
                Long foundId = getIdByName(smartdataurl, storage, collection, name);
                if (foundId != null) {
                    id = foundId;
                } else {
                    rob.setStatus(Response.Status.NOT_FOUND);
                    rob.addErrorMessage("No job found with name >" + name + "<.");
                    return rob.toResponse();
                }
            } catch (SmartDataAccessorException ex) {
                rob.setStatus(Response.Status.INTERNAL_SERVER_ERROR);
                rob.addErrorMessage("Error fetching job by name: " + ex.getMessage());
                return rob.toResponse();
            }
        }
        if (!jobrunner.jobIsRunning(smartdataurl, collection, storage, id)) {
            rob.setStatus(Response.Status.BAD_REQUEST);
            rob.addErrorMessage("Can't stop job >" + id + "< because job is not running.");
            return rob.toResponse();
        }
        if (!jobrunner.isStoppable(smartdataurl, collection, storage, id)) {
            rob.setStatus(Response.Status.CONFLICT);
            rob.addErrorMessage("Can't stop job >" + id + "< because it is not stoppable.");
            return rob.toResponse();
        }
        rob.add("result", jobrunner.stopJob(smartdataurl, collection, storage, id));
        rob.setStatus(Response.Status.OK);
        return rob.toResponse();
    }

    @GET
    @Path("/states")
    @Produces(MediaType.APPLICATION_JSON)
    @Operation(summary = "Job and pipeline runtime states",
            description = "jobs lists independent job states with their latest standalone log. pipelines lists "
                    + "every pipeline ID with state idle, waiting or running. currentRun is null or contains "
                    + "the chainrunid and steps (id, runid, step, state, lastlog). A step's lastlog is empty "
                    + "until that execution is logged. waitingRuns lists queued chainrunids in start order. "
                    + "Completed pipeline runs can be read from the log collection.")
    @APIResponse(responseCode = "200", description = "Runtime snapshot",
            content = @Content(mediaType = "application/json",
                    example = "{\"jobs\":[{\"id\":8,\"state\":\"never_started\",\"lastlog\":[]}],"
                            + "\"pipelines\":[{\"chainid\":5,\"state\":\"idle\",\"currentRun\":null,\"waitingRuns\":[]}]}"))
    @APIResponse(responseCode = "500", description = "Could not read state data")
    public Response states(
            @Parameter(description = "URL to smartdata instance") @QueryParam("smartdataurl") String smartdataurl,
            @Parameter(description = "Collection name where tasks are defined") @QueryParam("collection") String collection,
            @Parameter(description = "Storage name where tasks are defined") @QueryParam("storage") String storage) {
        ResponseObjectBuilder rob = new ResponseObjectBuilder();
        if (smartdataurl == null) {
            smartdataurl = "http://localhost:8080/SmartData";
        }
        if (smartdataurl.startsWith("/")) {
            smartdataurl = "http://localhost:8080" + smartdataurl;
        }
        if (collection == null) {
            collection = "datajobs";
        }
        if (storage == null) {
            storage = "public";
        }
        try {
            jobrunner.getStates(smartdataurl, collection, storage).forEach(rob::add);
        rob.setStatus(Response.Status.OK);
        } catch (de.smartdata.jobs.data.SmartDataAccessorException ex) {
            rob.addException(ex);
            rob.setStatus(Response.Status.INTERNAL_SERVER_ERROR);
        }
        return rob.toResponse();
    }

    @GET
    @Path("/effects")
    @Produces(MediaType.APPLICATION_JSON)
    @Operation(summary = "Declared side effects of jobs",
            description = "Lists for each job what it reads, writes, deletes, marks, creates as file, executes or sends, "
                    + "derived from its params and isolation flags (isolatedtables, relativepaths). SmartData effects carry "
                    + "smartdataurl, storage and collection, all others the param value. category is read, reversible (isolated "
                    + "via isolatedtables or relativepaths) or irreversible (breaking). Also reports derived or explicit "
                    + "reusability, retrying edges, and a warning when a retried job has irreversible effects.")
    @APIResponse(responseCode = "200", description = "Effects per job",
            content = @Content(mediaType = "application/json",
                    example = "{\"list\":[{\"id\":7,\"name\":\"store\",\"action\":\"WriteData\",\"isolatedtables\":true,\"relativepaths\":false,"
                            + "\"breaking\":false,\"reusable\":true,\"reusableSource\":\"derived\","
                            + "\"effects\":[{\"kind\":\"write\",\"category\":\"reversible\",\"breaking\":false,\"isolated\":true,"
                            + "\"param\":\"collection\",\"smartdataurl\":\"/SmartData\",\"storage\":\"smartmonitoring\",\"collection\":\"data_1\"}],"
                            + "\"retries\":[{\"edge\":3,\"pre_job_id\":6,\"chainid\":2,\"maxretries\":2,\"retrydelaysecs\":60}]}]}"))
    @APIResponse(responseCode = "500", description = "Could not read the jobs")
    public Response effects(
            @Parameter(description = "URL to smartdata instance") @QueryParam("smartdataurl") String smartdataurl,
            @Parameter(description = "Collection name where tasks are defined") @QueryParam("collection") String collection,
            @Parameter(description = "Storage name where tasks are defined") @QueryParam("storage") String storage,
            @Parameter(description = "Only this job") @QueryParam("id") Long id) {
        ResponseObjectBuilder rob = new ResponseObjectBuilder();
        if (smartdataurl == null) {
            smartdataurl = "http://localhost:8080/SmartData";
        }
        if (smartdataurl.startsWith("/")) {
            smartdataurl = "http://localhost:8080" + smartdataurl;
        }
        if (collection == null) {
            collection = "datajobs";
        }
        if (storage == null) {
            storage = "public";
        }
        try {
            rob.add("list", jobrunner.getEffects(smartdataurl, collection, storage, id));
            rob.setStatus(Response.Status.OK);
        } catch (de.smartdata.jobs.data.SmartDataAccessorException ex) {
            rob.addException(ex);
            rob.setStatus(Response.Status.INTERNAL_SERVER_ERROR);
        }
        return rob.toResponse();
    }

    @GET
    @Path("/stopAll")
    @Produces(MediaType.APPLICATION_JSON)
    @Operation(summary = "stopAll", description = "Stops all running jobs.")
    @APIResponse(responseCode = "200", description = "Jobs stopped")
    @APIResponse(
            responseCode = "500",
            description = "Error mesage",
            content = @Content(mediaType = "application/json",
                    example = "{\"errors\" : [ \" Could not stop jobs: Because of ... \"]}"))
    public Response stopAll() {
        ResponseObjectBuilder rob = new ResponseObjectBuilder();
        rob.add("result", jobrunner.stopAllJobs());
        return rob.toResponse();
    }

    @GET
    @Path("/activate")
    @Produces(MediaType.APPLICATION_JSON)
    @Operation(summary = "activate one job", description = "Activates one stopped job.")
    @APIResponse(responseCode = "200", description = "Job activated")
    @APIResponse(
            responseCode = "400",
            description = "Job is already active",
            content = @Content(mediaType = "application/json",
                    example = "{\"errors\" : [ \" Job is already active \"]}"))
    @APIResponse(
            responseCode = "500",
            description = "Error mesage",
            content = @Content(mediaType = "application/json",
                    example = "{\"errors\" : [ \" Could not activate jobs: Because of ... \"]}"))
    public Response activate(
            @Parameter(description = "URL to smartdata instance") @QueryParam("smartdataurl") String smartdataurl,
            @Parameter(description = "Collection name where tasks are defined") @QueryParam("collection") String collection,
            @Parameter(description = "Storage name where tasks are defined") @QueryParam("storage") String storage,
            @Parameter(description = "Jobs id") @QueryParam("id") Long id,
            @Parameter(description = "Jobs name") @QueryParam("name") String name) {
        ResponseObjectBuilder rob = new ResponseObjectBuilder();
        if (smartdataurl == null) {
            smartdataurl = "http://localhost:8080/SmartData";
        }
        if (smartdataurl.startsWith("/")) {
            smartdataurl = "http://localhost:8080" + smartdataurl;
        }
        if (collection == null) {
            collection = "datajobs";
        }
        if (storage == null) {
            storage = "public";
        }
        if (name != null) {
            try {
                Long foundId = getIdByName(smartdataurl, storage, collection, name);
                if (foundId != null) {
                    id = foundId;
                } else {
                    rob.setStatus(Response.Status.NOT_FOUND);
                    rob.addErrorMessage("No job found with name >" + name + "<.");
                    return rob.toResponse();
                }
            } catch (SmartDataAccessorException ex) {
                rob.setStatus(Response.Status.INTERNAL_SERVER_ERROR);
                rob.addErrorMessage("Error fetching job by name: " + ex.getMessage());
                return rob.toResponse();
            }
        }
        try {
            SmartDataAccessor sda = new SmartDataAccessor(smartdataurl);
            JsonObject params = Json.createObjectBuilder()
                    .add("storage", storage).add("collection", collection)
                    .add("filter", "id,eq," + id).add("size", 1).build();
            JsonObjectBuilder resultBuilder = Json.createObjectBuilder();
            JsonArray data = sda.fetchData(params, resultBuilder);
            if (!data.isEmpty()) {
                JsonObject job = data.getJsonObject(0);
                if (job.containsKey("active") && job.getBoolean("active")) {
                    rob.setStatus(Response.Status.BAD_REQUEST);
                    rob.addErrorMessage("Job with id >" + id + "< is already active.");
                    return rob.toResponse();
                }
            }
        } catch (SmartDataAccessorException ex) {
            rob.addException(ex);
            rob.setStatus(Response.Status.INTERNAL_SERVER_ERROR);
            return rob.toResponse();
        }
        rob.add("result", jobrunner.setActiveOfJob(smartdataurl, collection, storage, id, true));
        rob.setStatus(Response.Status.OK);
        return rob.toResponse();
    }

    @GET
    @Path("/deactivate")
    @Produces(MediaType.APPLICATION_JSON)
    @Operation(summary = "deactivate one job", description = "Deactivates one stopped job.")
    @APIResponse(responseCode = "200", description = "Job deactivated")
    @APIResponse(
            responseCode = "400",
            description = "Job is already inactive",
            content = @Content(mediaType = "application/json",
                    example = "{\"errors\" : [ \" Job is already inactive \"]}"))
    @APIResponse(
            responseCode = "500",
            description = "Error mesage",
            content = @Content(mediaType = "application/json",
                    example = "{\"errors\" : [ \" Could not deactivate jobs: Because of ... \"]}"))
    public Response deactivate(
            @Parameter(description = "URL to smartdata instance") @QueryParam("smartdataurl") String smartdataurl,
            @Parameter(description = "Collection name where tasks are defined") @QueryParam("collection") String collection,
            @Parameter(description = "Storage name where tasks are defined") @QueryParam("storage") String storage,
            @Parameter(description = "Jobs id") @QueryParam("id") Long id,
            @Parameter(description = "Jobs name") @QueryParam("name") String name) {
        ResponseObjectBuilder rob = new ResponseObjectBuilder();
        if (smartdataurl == null) {
            smartdataurl = "http://localhost:8080/SmartData";
        }
        if (smartdataurl.startsWith("/")) {
            smartdataurl = "http://localhost:8080" + smartdataurl;
        }
        if (collection == null) {
            collection = "datajobs";
        }
        if (storage == null) {
            storage = "public";
        }
        if (name != null) {
            try {
                Long foundId = getIdByName(smartdataurl, storage, collection, name);
                if (foundId != null) {
                    id = foundId;
                } else {
                    rob.setStatus(Response.Status.NOT_FOUND);
                    rob.addErrorMessage("No job found with name >" + name + "<.");
                    return rob.toResponse();
                }
            } catch (SmartDataAccessorException ex) {
                rob.setStatus(Response.Status.INTERNAL_SERVER_ERROR);
                rob.addErrorMessage("Error fetching job by name: " + ex.getMessage());
                return rob.toResponse();
            }
        }
        try {
            SmartDataAccessor sda = new SmartDataAccessor(smartdataurl);
            JsonObject params = Json.createObjectBuilder()
                    .add("storage", storage).add("collection", collection)
                    .add("filter", "id,eq," + id).add("size", 1).build();
            JsonObjectBuilder resultBuilder = Json.createObjectBuilder();
            JsonArray data = sda.fetchData(params, resultBuilder);
            if (!data.isEmpty()) {
                JsonObject job = data.getJsonObject(0);
                if (job.containsKey("active") && !job.getBoolean("active")) {
                    rob.setStatus(Response.Status.BAD_REQUEST);
                    rob.addErrorMessage("Job with id >" + id + "< is already inactive.");
                    return rob.toResponse();
                }
            }
        } catch (SmartDataAccessorException ex) {
            rob.addException(ex);
            rob.setStatus(Response.Status.INTERNAL_SERVER_ERROR);
            return rob.toResponse();
        }
        rob.add("result", jobrunner.setActiveOfJob(smartdataurl, collection, storage, id, false));
        rob.setStatus(Response.Status.OK);
        return rob.toResponse();
    }

    @GET
    @Path("/activateAndStart")
    @Produces(MediaType.APPLICATION_JSON)
    @Operation(summary = "activateAndStart",
            description = "Activates the job with the given id (if not already active) and then starts it. "
            + "Combines /activate and /start in a single call.")
    @APIResponse(
            responseCode = "200",
            description = "Job activated and started",
            content = @Content(
                    mediaType = "application/json",
                    example = "{\"activated\": true, \"started\": true, \"jobs\": [{\"id\": 1}]}"
            ))
    @APIResponse(
            responseCode = "400",
            description = "Job is already running",
            content = @Content(mediaType = "application/json",
                    example = "{\"errors\": [\"Can't start job >1< because job is already running.\"]}"))
    @APIResponse(
            responseCode = "500",
            description = "Error message",
            content = @Content(mediaType = "application/json",
                    example = "{\"errors\": [\"Could not activate or start job: Because of ...\"]}"))
    public Response activateAndStart(
            @Parameter(description = "URL to smartdata instance") @QueryParam("smartdataurl") String smartdataurl,
            @Parameter(description = "Collection name where tasks are defined") @QueryParam("collection") String collection,
            @Parameter(description = "Storage name where tasks are defined") @QueryParam("storage") String storage,
            @Parameter(description = "Jobs id") @QueryParam("id") Long id,
            @Parameter(description = "Jobs name") @QueryParam("name") String name) {

        Response activateResponse = activate(smartdataurl, collection, storage, id, name);
        if (activateResponse.getStatus() >= 500) {
            return activateResponse;
        }

        return start(smartdataurl, collection, storage, id, name);
    }

    @GET
    @Path("/deactivateAndStop")
    @Produces(MediaType.APPLICATION_JSON)
    @Operation(summary = "deactivateAndStop",
            description = "Stops the job with the given id (if currently running) and then deactivates it. "
            + "Combines /stop and /deactivate in a single call.")
    @APIResponse(
            responseCode = "200",
            description = "Job stopped and deactivated",
            content = @Content(
                    mediaType = "application/json",
                    example = "{\"stopped\": true, \"deactivated\": true}"
            ))
    @APIResponse(
            responseCode = "500",
            description = "Error message",
            content = @Content(mediaType = "application/json",
                    example = "{\"errors\": [\"Could not stop or deactivate job: Because of ...\"]}"))
    public Response deactivateAndStop(
            @Parameter(description = "URL to smartdata instance") @QueryParam("smartdataurl") String smartdataurl,
            @Parameter(description = "Collection name where tasks are defined") @QueryParam("collection") String collection,
            @Parameter(description = "Storage name where tasks are defined") @QueryParam("storage") String storage,
            @Parameter(description = "Jobs id") @QueryParam("id") Long id,
            @Parameter(description = "Jobs name") @QueryParam("name") String name) {

        Response stopResponse = stop(smartdataurl, collection, storage, id, name);
        if (stopResponse.getStatus() >= 500) {
            return stopResponse;
        }

        return deactivate(smartdataurl, collection, storage, id, name);
    }

    @GET
    @Path("/startOnce")
    @Produces(MediaType.APPLICATION_JSON)
    @Operation(summary = "startOnce",
            description = "Runs the job with the given id once now, whether it is active or not. "
            + "The job definition stays unchanged.")
    @APIResponse(
            responseCode = "200",
            description = "One execution accepted",
            content = @Content(
                    mediaType = "application/json",
                    example = "{\"job\": {\"id\": 1, \"runid\": \"b902579b-dcbd-4233-9695-57b86c2e0487\", \"executionmode\": \"once\"}}"
            ))
    @APIResponse(
            responseCode = "400",
            description = "Missing job identifier, invalid job configuration or job already running",
            content = @Content(mediaType = "application/json",
                    example = "{\"errors\": [\"Can't start job >1< because job is already running.\"]}"))
    @APIResponse(responseCode = "404", description = "No such job")
    @APIResponse(
            responseCode = "500",
            description = "Error message",
            content = @Content(mediaType = "application/json",
                    example = "{\"errors\": [\"Could not execute job once: Because of ...\"]}"))
    public Response startOnce(
            @Parameter(description = "URL to smartdata instance") @QueryParam("smartdataurl") String smartdataurl,
            @Parameter(description = "Collection name where tasks are defined") @QueryParam("collection") String collection,
            @Parameter(description = "Storage name where tasks are defined") @QueryParam("storage") String storage,
            @Parameter(description = "Jobs id") @QueryParam("id") Long id,
            @Parameter(description = "Jobs name") @QueryParam("name") String name) {
        ResponseObjectBuilder rob = new ResponseObjectBuilder();
        if (smartdataurl == null) {
            smartdataurl = "http://localhost:8080/SmartData";
        }
        if (smartdataurl.startsWith("/")) {
            smartdataurl = "http://localhost:8080" + smartdataurl;
        }
        if (collection == null) {
            collection = "datajobs";
        }
        if (storage == null) {
            storage = "public";
        }
        if (name != null) {
            try {
                Long foundId = getIdByName(smartdataurl, storage, collection, name);
                if (foundId != null) {
                    id = foundId;
                } else {
                    rob.setStatus(Response.Status.NOT_FOUND);
                    rob.addErrorMessage("No job found with name >" + name + "<.");
                    return rob.toResponse();
                }
            } catch (SmartDataAccessorException ex) {
                rob.setStatus(Response.Status.INTERNAL_SERVER_ERROR);
                rob.addErrorMessage("Error fetching job by name: " + ex.getMessage());
                return rob.toResponse();
            }
        }
        if (id == null) {
            rob.setStatus(Response.Status.BAD_REQUEST);
            rob.addErrorMessage("Parameter id or name is required.");
            return rob.toResponse();
        }
        try {
            rob.add("job", jobrunner.startOnce(smartdataurl, collection, storage, id));
            rob.setStatus(Response.Status.OK);
        } catch (NoSuchElementException ex) {
            rob.setStatus(Response.Status.NOT_FOUND);
            rob.addErrorMessage(ex.getMessage());
        } catch (IllegalArgumentException | IllegalStateException ex) {
            rob.setStatus(Response.Status.BAD_REQUEST);
            rob.addErrorMessage(ex.getMessage());
        } catch (JobRunnerException jrex) {
            rob.addException(jrex);
            rob.setStatus(Response.Status.INTERNAL_SERVER_ERROR);
        }

        rob.add("result", "Job >" + id + "< executed once and deactivated.");
        rob.setStatus(Response.Status.OK);
        return rob.toResponse();
    }

    private Long getIdByName(String smartdataurl, String storage, String collection, String name)
            throws SmartDataAccessorException {
        SmartDataAccessor sda = new SmartDataAccessor(smartdataurl);
        JsonObject params = Json.createObjectBuilder()
                .add("storage", storage).add("collection", collection)
                .add("filter", "name,eq," + name).add("size", 1).build();
        JsonObjectBuilder resultBuilder = Json.createObjectBuilder();
        JsonArray data = sda.fetchData(params, resultBuilder);
        if (!data.isEmpty()) {
            JsonObject record = data.getJsonObject(0);
            if (record.containsKey("id")) {
                return record.getJsonNumber("id").longValue();
            }
        }
        return null;
    }
}
