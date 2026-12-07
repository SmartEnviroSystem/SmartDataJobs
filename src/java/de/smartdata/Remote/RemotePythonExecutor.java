package de.smartdata.Remote;

import jakarta.json.Json;
import jakarta.json.JsonObject;
import jakarta.json.JsonObjectBuilder;
import net.schmizz.sshj.SSHClient;
import net.schmizz.sshj.connection.channel.direct.Session;
import net.schmizz.sshj.connection.channel.direct.Signal;
import net.schmizz.sshj.sftp.FileMode;
import net.schmizz.sshj.sftp.Response.StatusCode;
import net.schmizz.sshj.sftp.SFTPClient;
import net.schmizz.sshj.sftp.SFTPException;
import java.io.IOException;
import java.io.InputStream;
import java.net.Socket;
import java.nio.file.NoSuchFileException;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

/** Executes a Python file already installed in the ML server's script directory. */
public class RemotePythonExecutor {
    private static final int MAX_STDOUT_BYTES = 1_048_576;
    private final String user;
    private final String password;
    private final String host;
    private final int port;
    private final String python;
    private final String remoteWorkdir;

    public RemotePythonExecutor(String user, String password, String host, int port,
            String python, String remoteWorkdir) {
        this.user = user;
        this.password = password;
        this.host = host;
        this.port = port;
        this.python = python;
        this.remoteWorkdir = remoteWorkdir;
    }

    public static boolean isScriptPath(String path) {
        if (path == null || !path.endsWith(".py") || path.startsWith("/") || path.contains("\\") || path.matches("^[A-Za-z]:.*")
                || path.chars().anyMatch(Character::isISOControl)) {
            return false;
        }
        for (String part : path.split("/", -1)) {
            if (part.equals("..")) {
                return false;
            }
        }
        return true;
    }

    public JsonObject execute(String scriptPath, Map<String, String> environment, long timeoutSeconds) throws Exception {
        if (!isScriptPath(scriptPath)) {
            throw new IllegalArgumentException("Expected a relative Python script path");
        }
        if (environment == null || environment.entrySet().stream().anyMatch(entry ->
                !entry.getKey().matches("[A-Z][A-Z0-9_]*") || entry.getValue() == null
                || entry.getValue().indexOf('\0') >= 0)) {
            throw new IllegalArgumentException("Invalid Python process environment");
        }
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds);
        ExecutorService workers = Executors.newCachedThreadPool();
        AtomicReference<SSHClient> connection = new AtomicReference<>();
        AtomicReference<RunningProcess> active = new AtomicReference<>();
        Future<JsonObject> run = workers.submit(() -> {
            try (SSHClient client = new SSHClient()) {
                connection.set(client);
                client.loadKnownHosts();
                int remaining = remainingMillis(deadline);
                client.setConnectTimeout(remaining);
                client.setTimeout(remaining);
                client.connect(host, port);
                client.authPassword(user, password);
                return runInstalledScript(client, workers, active, deadline, scriptPath, environment);
            }
        });
        try {
            return run.get(remainingMillis(deadline), TimeUnit.MILLISECONDS);
        } catch (TimeoutException | InterruptedException ex) {
            RunningProcess running = active.get();
            if (running != null) {
                // SSH signal delivery is best effort. Bound the wait even when the network is down.
                Future<?> stop = workers.submit(() -> {
                    running.stop();
                    return null;
                });
                try {
                    stop.get(200, TimeUnit.MILLISECONDS);
                } catch (TimeoutException | ExecutionException ignored) {
                    // Closing the connection below also terminates the local SSH session.
                }
            }
            throw ex;
        } catch (ExecutionException ex) {
            if (ex.getCause() instanceof Exception cause) {
                throw cause;
            }
            throw ex;
        } finally {
            run.cancel(true);
            try {
                // Unblock SSH reads and writes even if the peer stops responding.
                SSHClient client = connection.get();
                Socket socket = client == null ? null : client.getSocket();
                if (socket != null) {
                    socket.close();
                }
            } finally {
                workers.shutdownNow();
            }
        }
    }

    private JsonObject runInstalledScript(SSHClient client, ExecutorService workers,
            AtomicReference<RunningProcess> active, long deadline, String scriptPath,
            Map<String, String> environment) throws Exception {
        String file = resolveScript(client, scriptPath);
        boolean nativeTimeout;
        try (Session probe = client.startSession()) {
            Session.Command check = probe.exec("command -v timeout >/dev/null 2>&1");
            check.join();
            nativeTimeout = Integer.valueOf(0).equals(check.getExitStatus());
        }
        try (Session session = client.startSession()) {
            StringBuilder command = new StringBuilder("env");
            environment.forEach((key, value) -> command.append(' ').append(key).append('=').append(quote(value)));
            command.append(' ').append(quote(python)).append(" -B -u -- ").append(quote(file));
            int remainingMs = remainingMillis(deadline);
            if (nativeTimeout) {
                long seconds = (remainingMs + 999L) / 1000;
                command.insert(0, "timeout -k 1 " + seconds + " ");
            }
            String cwd = remoteWorkdir.startsWith("/") ? remoteWorkdir : "./" + remoteWorkdir;
            Session.Command process = session.exec("cd " + quote(cwd) + " && exec " + command);
            process.getOutputStream().close();
            RunningProcess running = new RunningProcess(process, nativeTimeout);
            active.set(running);
            if (Thread.currentThread().isInterrupted() || System.nanoTime() >= deadline) {
                running.stop();
                throw new TimeoutException("Python script timeout");
            }
            return awaitExit(process, workers, environment);
        }
    }

    private record RunningProcess(Session.Command command, boolean supervised) {
        void stop() throws IOException {
            // Let the host's timeout utility forward TERM and escalate to its process group.
            command.signal(supervised ? Signal.TERM : Signal.KILL);
        }
    }

    private String resolveScript(SSHClient client, String path) throws IOException {
        try (SFTPClient sftp = client.newSFTPClient()) {
            String root = sftp.canonicalize(remoteWorkdir);
            if (sftp.stat(root).getType() != FileMode.Type.DIRECTORY) {
                throw new IOException("Configured ML script directory is not a directory");
            }
            String prefix = root.endsWith("/") ? root : root + "/";
            try {
                String file = sftp.canonicalize(prefix + path);
                if (!file.startsWith(prefix) || !file.endsWith(".py")
                        || sftp.stat(file).getType() != FileMode.Type.REGULAR) {
                    throw new NoSuchFileException(path);
                }
                return file;
            } catch (SFTPException ex) {
                if (ex.getStatusCode() == StatusCode.NO_SUCH_FILE || ex.getStatusCode() == StatusCode.NO_SUCH_PATH) {
                    throw new NoSuchFileException(path);
                }
                throw ex;
            }
        }
    }

    private JsonObject awaitExit(Session.Command process, ExecutorService workers,
            Map<String, String> environment) throws Exception {
        // stdout carries only the small output-reference JSON, never dataset rows.
        Future<String> stdout = workers.submit(() -> readOutput(process.getInputStream(), MAX_STDOUT_BYTES));
        Future<String> stderr = workers.submit(() -> readDiagnostic(process.getErrorStream(), 256_000));
        process.join();
        String out = stdout.get();
        String err = redact(stderr.get(), environment);
        Integer exit = process.getExitStatus();
        if (exit == null || exit != 0) {
            JsonObjectBuilder error = Json.createObjectBuilder()
                    .add("code", "SCRIPT_EXIT_NONZERO")
                    .add("message", "Remote Python-Prozess fehlgeschlagen.")
                    .add("exitCode", exit == null ? -1 : exit);
            JsonObjectBuilder failure = Json.createObjectBuilder().add("state", "failed");
            if (!err.isBlank()) {
                failure.add("statemsg", err.length() > 4000 ? err.substring(0, 4000) : err);
                error.add("stderr", err.length() > 4000 ? err.substring(0, 4000) : err);
            }
            return failure.add("error", error).build();
        }
        return Json.createObjectBuilder().add("state", "finished")
                .add("exitCode", exit).add("stdout", out).build();
    }

    private static int remainingMillis(long deadline) throws TimeoutException {
        long nanos = deadline - System.nanoTime();
        if (nanos <= 0 || Thread.currentThread().isInterrupted()) {
            throw new TimeoutException("Python script timeout");
        }
        return (int) Math.max(1L, TimeUnit.NANOSECONDS.toMillis(nanos));
    }

    private static String quote(String value) {
        return "'" + value.replace("'", "'\\''") + "'";
    }

    private static String readOutput(InputStream input, int maxBytes) throws IOException {
        try (input; var out = new java.io.ByteArrayOutputStream(Math.min(maxBytes, 8192))) {
            byte[] buffer = new byte[8192];
            int count;
            while ((count = input.read(buffer)) != -1) {
                if (out.size() + count > maxBytes) {
                    throw new IOException("Python output reference exceeds the maximum size.");
                }
                out.write(buffer, 0, count);
            }
            return out.toString(java.nio.charset.StandardCharsets.UTF_8);
        }
    }

    private static String redact(String diagnostic, Map<String, String> environment) {
        String safe = diagnostic;
        for (String value : environment.values()) {
            if (value != null && !value.isEmpty()) {
                safe = safe.replace(value, "[redacted]");
            }
        }
        return safe;
    }

    private static String readDiagnostic(InputStream input, int maxBytes) throws IOException {
        try (input; var out = new java.io.ByteArrayOutputStream(Math.min(maxBytes, 8192))) {
            byte[] buffer = new byte[8192];
            int count;
            while ((count = input.read(buffer)) != -1) {
                int remaining = maxBytes - out.size();
                if (remaining > 0) {
                    out.write(buffer, 0, Math.min(remaining, count));
                }
            }
            return out.toString(java.nio.charset.StandardCharsets.UTF_8);
        }
    }
}
