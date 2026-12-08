package de.smartdata.jobs.rest;

import de.fhbielefeld.smartuser.annotations.SmartUserAuth;
import de.smartdata.jobs.data.SmartDataAccessorException;
import de.smartdata.jobs.threads.JobRunner;
import jakarta.json.Json;
import jakarta.json.JsonObject;
import jakarta.servlet.ServletContext;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.GET;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.Produces;
import jakarta.ws.rs.QueryParam;
import jakarta.ws.rs.core.Context;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.SecurityContext;
import java.io.IOException;
import java.nio.charset.StandardCharsets;

@Path("/pipelineMigration")
@Produces(MediaType.APPLICATION_JSON)
public class PipelineMigrationResource {

    @Context
    private SecurityContext security;

    @Context
    private ServletContext servlet;

    @GET
    @SmartUserAuth
    public Response preview(@QueryParam("target") String target) {
        return migrate(target, null);
    }

    @POST
    @SmartUserAuth
    @Consumes(MediaType.APPLICATION_JSON)
    public Response apply(@QueryParam("target") String target, JsonObject expected) {
        if (expected == null) {
            return error(Response.Status.BAD_REQUEST, "Bitte zuerst die Migrationsvorschau laden.");
        }
        return migrate(target, expected);
    }

    private Response migrate(String target, JsonObject expected) {
        if (security.getUserPrincipal() == null) {
            return error(Response.Status.FORBIDDEN, "Für die Migration ist eine SmartUser-Anmeldung erforderlich.");
        }
        if (target == null || !target.matches("[A-Za-z0-9_-]+")) {
            return error(Response.Status.BAD_REQUEST, "Ungültiges SmartData-Ziel.");
        }
        try (var script = servlet.getResourceAsStream("/WEB-INF/AddLegacyPipelines.sql")) {
            if (script == null) {
                return error(Response.Status.INTERNAL_SERVER_ERROR, "Das Pipeline-Schema fehlt in der Anwendung.");
            }
            String ddl = new String(script.readAllBytes(), StandardCharsets.UTF_8);
            return Response.ok(JobRunner.getInstance().migrateLegacyPipelines("/" + target, ddl, expected))
                    .header("Cache-Control", "no-store").build();
        } catch (IllegalStateException ex) {
            return error(Response.Status.CONFLICT, ex.getMessage());
        } catch (IOException | SmartDataAccessorException ex) {
            return error(Response.Status.INTERNAL_SERVER_ERROR, ex.getMessage());
        }
    }

    private static Response error(Response.Status status, String message) {
        return Response.status(status).entity(Json.createObjectBuilder().add("error", message).build()).build();
    }
}
