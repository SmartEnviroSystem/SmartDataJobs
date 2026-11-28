package de.smartdata.jobs.pipelines;

/** A failure before the runner starts executing actions. */
public final class PipelineStartException extends Exception {
    public enum Reason {
        PIPELINE_NOT_FOUND, INVALID_DEFINITION, FORBIDDEN, STORAGE_UNAVAILABLE
    }

    private final Reason reason;

    public PipelineStartException(Reason reason, String message) {
        this(reason, message, null);
    }

    public PipelineStartException(Reason reason, String message, Throwable cause) {
        super(message, cause);
        this.reason = reason;
    }

    public Reason reason() {
        return reason;
    }
}
