package de.smartdata.jobs.rest;

import de.fhbielefeld.smartuser.annotations.SmartUserAuth;
import de.fhbielefeld.smartuser.securitycontext.SmartPrincipal;
import de.smartdata.jobs.actions.ActionFactory;
import de.smartdata.jobs.pipelines.PipelineStartException;
import de.smartdata.jobs.services.PipelineService;
import jakarta.json.Json;
import jakarta.json.JsonNumber;
import jakarta.json.JsonObject;
import jakarta.json.JsonValue;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.CookieParam;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.ProcessingException;
import jakarta.ws.rs.ServiceUnavailableException;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.SecurityContext;
import org.eclipse.microprofile.openapi.annotations.Operation;

@Path("/pipelineexecution")
@Produces(MediaType.APPLICATION_JSON)
public class PipelineResource {
    private final PipelineService pipelines = new PipelineService();

    @GET
    @Path("/getActionsDescription")
    @Operation(summary = "List executable pipeline actions and their parameters")
    public JsonObject getActionsDescription() {
        return Json.createObjectBuilder().add("actions", ActionFactory.descriptions()).build();
    }

    @POST
    @Path("/run")
    @SmartUserAuth
    @Consumes(MediaType.APPLICATION_JSON)
    @Operation(summary = "Run a stored pipeline with JSON input",
            description = "Accepts pipelineId and optional input. Returns terminal outputs and unhandled step failures.")
    public Response run(JsonObject request,
                        @Context SecurityContext security,
                        @CookieParam("authtoken") String token,
                        @Context HttpServletRequest servlet) {
        if (!(security.getUserPrincipal() instanceof SmartPrincipal principal)) {
            return error(401, "UNAUTHENTICATED", "SmartUser authentication required");
        }
        long pipelineId = requestedPipelineId(request);
        if (pipelineId <= 0) {
            return error(400, "INVALID_REQUEST", "pipelineId must be a positive integer");
        }

        PipelineAccess access = new PipelineAccess(principal, token, servlet);
        try {
            if (!access.allows("pipelineexecution.run")) {
                return error(403, "FORBIDDEN", "Pipeline execution permission required");
            }
            JsonValue input = request.getOrDefault("input", JsonValue.EMPTY_JSON_OBJECT);
            JsonObject result = pipelines.run(pipelineId, input, () -> access.allows("pythonexecution.run"));
            return Response.ok(result).build();
        } catch (PipelineStartException ex) {
            int status = switch (ex.reason()) {
                case PIPELINE_NOT_FOUND -> 404;
                case INVALID_DEFINITION -> 422;
                case FORBIDDEN -> 403;
                case STORAGE_UNAVAILABLE -> 503;
            };
            return error(status, ex.reason().name(), ex.getMessage());
        } catch (ServiceUnavailableException | ProcessingException ex) {
            return error(503, "AUTH_UNAVAILABLE", "Could not verify execution grants");
        }
    }

    private static long requestedPipelineId(JsonObject request) {
        if (request == null || !(request.get("pipelineId") instanceof JsonNumber number)) {
            return 0;
        }
        try {
            return number.longValueExact();
        } catch (ArithmeticException ex) {
            return 0;
        }
    }

    private static Response error(int status, String code, String message) {
        JsonObject body = Json.createObjectBuilder()
                .add("state", "failed")
                .add("error", Json.createObjectBuilder().add("code", code).add("message", message))
                .build();
        return Response.status(status).entity(body).build();
    }
}
