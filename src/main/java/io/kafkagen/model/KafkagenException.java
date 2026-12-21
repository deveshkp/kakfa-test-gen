package io.kafkagen.model;

/**
 * Runtime exception carrying an optional CLI exit code (default {@code 1}).
 */
public class KafkagenException extends RuntimeException {

    private final int exitCode;

    public KafkagenException(String message) {
        this(1, message, null);
    }

    public KafkagenException(String message, Throwable cause) {
        this(1, message, cause);
    }

    public KafkagenException(int exitCode, String message) {
        this(exitCode, message, null);
    }

    public KafkagenException(int exitCode, String message, Throwable cause) {
        super(message, cause);
        this.exitCode = exitCode;
    }

    public int getExitCode() {
        return exitCode;
    }
}
