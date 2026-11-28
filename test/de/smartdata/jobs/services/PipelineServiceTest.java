package de.smartdata.jobs.services;

import de.smartdata.jobs.pipelines.PipelineDefinition;
import de.smartdata.jobs.pipelines.PipelineRunner;
import de.smartdata.jobs.pipelines.PipelineStartException;
import de.smartdata.jobs.pipelines.PipelineStartException.Reason;
import de.smartdata.jobs.pipelines.PipelineStore;
import jakarta.json.Json;
import jakarta.json.JsonObject;
import jakarta.json.JsonValue;
import java.io.StringReader;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.junit.Test;
import static org.junit.Assert.*;

public class PipelineServiceTest {
    private final List<String> calls = new ArrayList<>();
    private final JsonObject input = Json.createObjectBuilder().add("sensorId", 17).build();
    private JsonValue definition = graphWithRecovery("PythonAction");

    private final PipelineStore store = new PipelineStore() {
        @Override
        public Optional<JsonValue> load(long id) {
            assertEquals(42L, id);
            calls.add("load");
            return Optional.ofNullable(definition);
        }
    };
    private final PipelineRunner runner = new PipelineRunner() {
        @Override
        public JsonObject run(PipelineDefinition graph, JsonValue suppliedInput) {
            assertSame(input, suppliedInput);
            calls.add("run");
            return Json.createObjectBuilder().add("state", "finished").build();
        }
    };
    private final PipelineService service = new PipelineService(store, runner);

    @Test
    public void deniesPythonOnErrorBranchBeforeRunnerStarts() {
        PipelineStartException failure = assertThrows(PipelineStartException.class, () -> run(false));

        assertEquals(Reason.FORBIDDEN, failure.reason());
        assertEquals(List.of("load", "check Python"), calls);
    }

    @Test
    public void checksPythonPermissionBeforeRunningTheLoadedGraph() throws PipelineStartException {
        JsonObject result = run(true);

        assertEquals(List.of("load", "check Python", "run"), calls);
        assertEquals("finished", result.getString("state"));
        assertEquals(42, result.getInt("pipelineId"));
    }

    @Test
    public void runsWithoutLookingUpPythonPermissionForOrdinaryActions() throws PipelineStartException {
        definition = graphWithRecovery("WriteData");
        run(false);

        assertEquals(List.of("load", "run"), calls);
    }

    @Test
    public void distinguishesMissingPipelineFromLegacyRowWithoutGraph() {
        definition = null;
        PipelineStartException missing = assertThrows(PipelineStartException.class, () -> run(true));
        assertEquals(Reason.PIPELINE_NOT_FOUND, missing.reason());

        definition = JsonValue.NULL;
        PipelineStartException legacy = assertThrows(PipelineStartException.class, () -> run(true));
        assertEquals(Reason.INVALID_DEFINITION, legacy.reason());
        assertEquals(List.of("load", "load"), calls);
    }

    private JsonObject run(boolean mayRunPython) throws PipelineStartException {
        return service.run(42L, input, () -> {
            calls.add("check Python");
            return mayRunPython;
        });
    }

    private static JsonObject graphWithRecovery(String recoveryAction) {
        String json = """
                {"entry":"read",
                 "steps":{"read":{"action":"ReadData"}, "recover":{"action":"%s"}},
                 "connections":[{"from":"read", "on":"error", "to":"recover"}]}
                """.formatted(recoveryAction);
        try (var reader = Json.createReader(new StringReader(json))) {
            return reader.readObject();
        }
    }
}
