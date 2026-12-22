package de.smartdata.jobs.actions;

import de.fhbielefeld.scl.logger.Logger;
import de.fhbielefeld.scl.logger.message.Message;
import de.fhbielefeld.scl.logger.message.MessageLevel;
import de.smartdata.jobs.data.JobTransaction;
import jakarta.json.Json;
import jakarta.json.JsonArray;
import jakarta.json.JsonObject;
import jakarta.json.JsonObjectBuilder;
import jakarta.json.bind.Jsonb;
import jakarta.json.bind.JsonbBuilder;

import java.io.IOException;
import java.nio.file.DirectoryNotEmptyException;
import java.net.NetworkInterface;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.time.LocalDate;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Enumeration;
import java.util.Map;
import java.util.Optional;

public class CreateFlagFileAction extends Action {

    private static final ZoneId ZONE = ZoneId.of("Europe/Berlin");
    private String filePath;

    @Override
    public JsonArray getParamsDescription() {
        return Json.createArrayBuilder()
                .add(Json.createObjectBuilder()
                        .add("name", "file_path")
                        .add("effect", "file")
                        .add("reversible", true)
                        .add("type", "string")
                        .add("description", "Path where the flag file should be created")
                        .add("optional", false))
                .build();
    }

    @Override
    public void setParams(JsonObject params) throws ActionConfigurationException {
        this.filePath = params.getString("file_path", null);
        if (this.filePath == null || this.filePath.isEmpty()) {
            throw new ActionConfigurationException("Parameter >file_path< is missing.");
        }
    }

    @Override
    public JsonObject call() {
        JsonObjectBuilder result = Json.createObjectBuilder();

        try {
            Path targetPath = isRelativePaths()
                    ? resolveStagedPath(filePath)
                    : Paths.get(filePath).toAbsolutePath();
            String measurementId = generateMeasurementId(targetPath);
            System.out.print("1");
            writeJsonFile(targetPath, measurementId);
            System.out.print("11");

            result
                    .add("status", 200)
                    .add("state", "finished")
                    .add("message", "Flag file created successfully")
                    .add("measurementProcessId", measurementId)
                    //TEST 
                    .add("finish", true)
                    .add("file_Path", filePath);
            if (isRelativePaths() && getStagingDir() != null) {
                result.add("stagingDir", getStagingDir().toString());
            }
            return result.build();

        } catch (IOException e) {
            Logger.addMessage(new Message("Error creating flag file: " + e.getLocalizedMessage(), MessageLevel.ERROR));
            return result
                    .add("status", 500)
                    .add("state", "failed")
                    .add("statemsg", "Error creating flag file: " + e.getMessage())
                    .add("message", "Error creating flag file: " + e.getMessage())
                    .build();
        }
    }

    /**
     * Creates or overwrites the JSON file with the measurement ID and
     * timestamps.
     */
    private void writeJsonFile(Path path, String data) throws IOException {
        Path directories = path.getParent();
        Path firstCreated = null;
        for (Path dir = directories; dir != null && !Files.exists(dir); dir = dir.getParent()) {
            firstCreated = dir;
        }
        byte[] previous = Files.exists(path) ? Files.readAllBytes(path) : null;
        Path createdRoot = firstCreated;
        JobTransaction.onRollback(() -> undoWrite(path, previous, createdRoot));

        if (directories != null) {
            Files.createDirectories(directories);
        }

        DateTimeFormatter formatter = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ssXXX");
        String timestamp = ZonedDateTime.now(ZONE).format(formatter);

        Jsonb jsonb = JsonbBuilder.create();

        JsonObject finalJsonObject = Json.createObjectBuilder()
                .add("measurementProcessId", data)
                .add("timestamp", timestamp)
                .add("last_use", timestamp)
                .build();

        String finalJson = jsonb.toJson(finalJsonObject);
        Files.writeString(path, finalJson, StandardCharsets.UTF_8);
    }

    /** Restores the previous file, or removes the file and the directories this run created. */
    private static void undoWrite(Path path, byte[] previous, Path createdRoot) {
        try {
            if (previous != null) {
                Files.write(path, previous);
                return;
            }
            Files.deleteIfExists(path);
            if (createdRoot != null) {
                for (Path dir = path.getParent(); dir != null && dir.startsWith(createdRoot); dir = dir.getParent()) {
                    try {
                        Files.deleteIfExists(dir);
                    } catch (DirectoryNotEmptyException ex) {
                        break;
                    }
                }
            }
        } catch (IOException ex) {
            Logger.addMessage(new Message("Could not undo flag file " + path + ": " + ex.getLocalizedMessage(), MessageLevel.ERROR));
        }
    }

    /**
     * Generates a new measurement ID in the format MAC_DATE_COUNTER (e.g.
     * 00a0c9_20251201_001). If measurements already exist for today, the
     * counter is incremented.
     */
    private String generateMeasurementId(Path path) throws IOException {
        LocalDate today = LocalDate.now(ZONE);
        int newNumber = 1;

        Optional<String> lastIdOpt = readLastMeasurementId(path);
        if (lastIdOpt.isPresent()) {
            String lastId = lastIdOpt.get();
            String[] parts = lastId.split("_");
            if (parts.length == 3) {
                String datePart = parts[1];
                String numPart = parts[2];

                LocalDate lastDate = LocalDate.parse(datePart, DateTimeFormatter.BASIC_ISO_DATE);

                if (lastDate.equals(today)) {
                    int lastNumber = Integer.parseInt(numPart);
                    newNumber = lastNumber + 1;
                }
            }
        }

        String mac = getMacAddress().orElse("000000000000").replace(":", "");
        String number = String.format("%03d", newNumber);

        return mac + "_" + today.format(DateTimeFormatter.BASIC_ISO_DATE) + "_" + number;
    }

    /**
     * Retrieves the MAC address of the first available and active network
     * interface.
     */
    private Optional<String> getMacAddress() {
        try {
            Enumeration<NetworkInterface> ifaces = NetworkInterface.getNetworkInterfaces();
            while (ifaces.hasMoreElements()) {
                NetworkInterface ni = ifaces.nextElement();
                if (ni.isLoopback() || !ni.isUp()) {
                    continue;
                }

                byte[] mac = ni.getHardwareAddress();
                if (mac == null || mac.length == 0) {
                    continue;
                }

                StringBuilder sb = new StringBuilder();
                for (byte b : mac) {
                    sb.append(String.format("%02x", b));
                }
                return Optional.of(sb.toString());
            }
        } catch (Exception e) {
            Logger.addMessage(new Message("Error MAC: " + e.getLocalizedMessage(), MessageLevel.ERROR));
        }
        return Optional.empty();
    }

    /**
     * Reads the measurement ID from the existing JSON file, if it exists.
     */
    private Optional<String> readLastMeasurementId(Path path) {
        if (!Files.exists(path)) {
            return Optional.empty();
        }

        try {
            String json = Files.readString(path);
            Jsonb jsonb = JsonbBuilder.create();
            Map<String, Object> map = jsonb.fromJson(json, Map.class);

            if (map.containsKey("measurementProcessId")) {
                return Optional.of(map.get("measurementProcessId").toString());
            }
        } catch (Exception ignored) {
        }

        return Optional.empty();
    }
}
