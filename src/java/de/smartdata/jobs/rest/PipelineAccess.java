package de.smartdata.jobs.rest;

import de.fhbielefeld.smartuser.config.Configuration;
import de.fhbielefeld.smartuser.db.DatabaseAccess;
import de.fhbielefeld.smartuser.securitycontext.SmartPrincipal;
import jakarta.json.JsonArray;
import jakarta.json.JsonObject;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.ws.rs.ServiceUnavailableException;
import jakarta.ws.rs.client.Client;
import jakarta.ws.rs.client.ClientBuilder;
import jakarta.ws.rs.core.MediaType;
import jakarta.ws.rs.core.Response;
import jakarta.ws.rs.core.UriBuilder;
import java.net.URI;
import java.util.concurrent.TimeUnit;

/** Checks the caller's execution grants before a pipeline starts any action. */
final class PipelineAccess {
    private final Configuration config = new Configuration();
    private final String username;
    private final String token;
    private final HttpServletRequest request;

    PipelineAccess(SmartPrincipal principal, String token, HttpServletRequest request) {
        this.username = principal.getName();
        this.token = token;
        this.request = request;
    }

    boolean allows(String operation) {
        if (username == null || username.isBlank() || token == null || !token.matches("[a-fA-F0-9]{32}")) {
            return false;
        }
        String resource = "rest." + config.getModuleName() + "." + operation;
        String authMode = config.getProperty("authmode");
        if ("jdbc".equals(authMode)) {
            DatabaseAccess db = new DatabaseAccess(config);
            return username.equals(db.getUsername(token)) && db.hasRight(token, resource, "POST");
        }
        if ("rest".equals(authMode)) {
            return hasRestGrant(resource);
        }
        return false;
    }

    private boolean hasRestGrant(String resource) {
        URI endpoint = rightsEndpoint(resource);
        try (Client client = ClientBuilder.newBuilder()
                    .connectTimeout(5, TimeUnit.SECONDS)
                    .readTimeout(10, TimeUnit.SECONDS)
                    .property("jersey.config.client.followRedirects", false)
                    .build();
             Response response = client.target(endpoint)
                    .request(MediaType.APPLICATION_JSON)
                    .cookie("authtoken", token)
                    .get()) {
            int status = response.getStatus();
            if (status == 401 || status == 403) {
                return false;
            }
            if (status != 200) {
                throw new ServiceUnavailableException();
            }
            JsonArray grants = response.readEntity(JsonObject.class).getJsonArray("list");
            if (grants == null) {
                throw new ServiceUnavailableException();
            }
            // SmartUser may also list grants for neighbouring paths or individual records.
            for (JsonObject grant : grants.getValuesAs(JsonObject.class)) {
                if (resource.equals(grant.getString("path", null))) {
                    String method = grant.getString("action", null);
                    if ("POST".equals(method) || "*".equals(method)) {
                        return true;
                    }
                }
            }
            return false;
        }
    }

    private URI rightsEndpoint(String resource) {
        String server = config.getProperty("smartuser.url");
        if (server == null || server.isBlank()) {
            throw new ServiceUnavailableException();
        }
        URI base = URI.create(server);
        if (!base.isAbsolute()) {
            // Resolve relative configuration against the local listener, independent of the Host header.
            base = UriBuilder.fromPath("/")
                    .scheme(request.isSecure() ? "https" : "http")
                    .host("localhost")
                    .port(request.getLocalPort())
                    .path(base.getPath())
                    .build();
        }
        UriBuilder endpoint = UriBuilder.fromUri(base);
        if (!base.getPath().replaceAll("/+$", "").endsWith("/smartuser")) {
            endpoint.path("smartuser");
        }
        return endpoint.path("userrights/list")
                .queryParam("username", username)
                .queryParam("resource", resource)
                .build();
    }
}
