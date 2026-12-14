package de.smartdata.jobs.rest;

import de.fhbielefeld.scl.rest.util.ResponseObjectBuilder;
import de.smartdata.jobs.actions.ActionDocumentation;
import de.smartdata.jobs.threads.JobRunner;
import de.smartdata.jobs.threads.JobRunnerException;
import de.smartdata.jobs.data.SmartDataAccessor;
import de.smartdata.jobs.data.SmartDataAccessorException;
import jakarta.json.Json;
import jakarta.json.JsonArray;
import jakarta.json.JsonArrayBuilder;
import jakarta.json.JsonException;
import jakarta.json.JsonString;
import jakarta.json.JsonObject;
import jakarta.json.JsonObjectBuilder;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import org.eclipse.microprofile.openapi.annotations.Operation;
import org.eclipse.microprofile.openapi.annotations.media.Content;
import org.eclipse.microprofile.openapi.annotations.parameters.Parameter;
import org.eclipse.microprofile.openapi.annotations.responses.APIResponse;
import java.io.StringReader;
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
    @Path("/startAll")
    @Produces(MediaType.APPLICATION_JSON)
    @Operation(summary = "startAll",
            description = "Starts all defined jobs.")
    @APIResponse(
            responseCode = "200",
            description = "Jobs started",
            content = @Content(
                    mediaType = "application/json",
                    example = "{\"jobs\" : [{\"id\" :  1, \"name\" : \"job1\"}]}"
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
            JsonArray jobsinfos = jobrunner.startAll(smartdataurl, collection, storage);
            rob.add("jobs", jobsinfos);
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
            description = "Starts the job with the given id.")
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
                    + "The returned chainrunid identifies the run in the log and for /replay and /pipelineWriteConflicts. "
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
        } catch (SmartDataAccessorException ex) {
            rob.addException(ex);
            rob.setStatus(Response.Status.INTERNAL_SERVER_ERROR);
        }
        return rob.toResponse();
    }

    @GET
    @Path("/pipelineWriteConflicts")
    @Produces(MediaType.APPLICATION_JSON)
    @Operation(summary = "Read blocked writes to pipeline source tables",
            description = "Returns recorded SOURCE_AS_TARGET errors for the chainrunid from /startPipeline. "
                    + "The conflicts array is empty until a matching error is logged.")
    @APIResponse(responseCode = "200", description = "Recorded write conflicts")
    @APIResponse(responseCode = "400", description = "Missing or invalid chainrunid")
    @APIResponse(responseCode = "500", description = "Could not read the run log")
    public Response pipelineWriteConflicts(
            @QueryParam("smartdataurl") String smartdataurl,
            @QueryParam("collection") String collection,
            @QueryParam("storage") String storage,
            @QueryParam("chainrunid") String chainrunid) {
        ResponseObjectBuilder rob = new ResponseObjectBuilder();
        UUID runId;
        try {
            runId = UUID.fromString(chainrunid == null ? "" : chainrunid.trim());
        } catch (IllegalArgumentException ex) {
            rob.setStatus(Response.Status.BAD_REQUEST);
            rob.addErrorMessage("chainrunid must be a UUID.");
            return rob.toResponse();
        }

        if (smartdataurl == null) {
            smartdataurl = "http://localhost:8080/SmartData";
        } else if (smartdataurl.startsWith("/")) {
            smartdataurl = "http://localhost:8080" + smartdataurl;
        }
        try {
            SmartDataAccessor accessor = new SmartDataAccessor(smartdataurl);
            JsonArray runs = accessor.fetchRunsOfChain(storage == null ? "public" : storage,
                    collection == null ? "datajobs" : collection, runId);
            JsonArrayBuilder conflicts = Json.createArrayBuilder();
            for (JsonObject run : runs.getValuesAs(JsonObject.class)) {
                if (!(run.get("result") instanceof JsonString loggedResult)) {
                    continue;
                }
                try (var reader = Json.createReader(new StringReader(loggedResult.getString()))) {
                    if (reader.readValue() instanceof JsonObject result
                            && result.get("error") instanceof JsonObject error
                            && Json.createValue("SOURCE_AS_TARGET").equals(error.get("code"))
                            && error.get("message") instanceof JsonString message) {
                        conflicts.add(Json.createObjectBuilder().add("runid", run.getString("runid"))
                                .add("jobid", run.getJsonNumber("datajob_id"))
                                .add("code", "SOURCE_AS_TARGET").add("message", message));
                    }
                } catch (JsonException ex) {
                    // Older log rows can contain plain text in the result column.
                }
            }
            rob.add("chainrunid", runId.toString());
            rob.add("conflicts", conflicts.build());
            rob.setStatus(Response.Status.OK);
        } catch (SmartDataAccessorException ex) {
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
            + "A waiting timer keeps its schedule. The job definition stays unchanged.")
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
