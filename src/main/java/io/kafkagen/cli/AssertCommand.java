package io.kafkagen.cli;

import io.kafkagen.model.AssertionResult;
import io.kafkagen.model.DatasetRecord;
import io.kafkagen.model.KafkagenContext;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.Callable;

/**
 * Consumes Kafka records and asserts them against an expected JSON or YAML dataset.
 */
@Command(
        name = "assert",
        mixinStandardHelpOptions = true,
        description = "Assert that Kafka topic records match an expected dataset."
)
public class AssertCommand extends BaseCommand implements Callable<Integer> {

    private static final long NOW_SENTINEL = -1L;

    @Option(names = {"-f", "--file"}, required = true, paramLabel = "<file>",
            description = "Path to the expected JSON or YAML dataset file.")
    private Path datasetFile;

    @Option(names = {"-s", "--strict"}, description = "Enable strict matching (reject extra fields/headers).")
    private boolean strict;

    @Option(names = {"-t", "--timestamp"}, arity = "0..1", fallbackValue = "-1", paramLabel = "<startTimestamp>",
            description = "Only inspect records with timestamp >= epoch ms (omit value to use current time).")
    private Long startTimestamp;

    @Option(names = {"--timeout"}, defaultValue = "10000", paramLabel = "<ms>",
            description = "Maximum time to wait for matching records in milliseconds (default: ${DEFAULT-VALUE}).")
    private long timeoutMs;

    @Option(names = {"--plain"}, description = "Force plain JSON/String deserialization without Schema Registry.")
    private boolean plain;

    @Parameters(index = "0", arity = "0..1", paramLabel = "<topic>",
            description = "Default Kafka topic (optional if dataset records define 'topic').")
    private String topic;

    @Override
    public Integer call() {
        KafkagenContext context = plain ? withoutRegistry(activeContext()) : activeContext();
        Long effectiveTimestamp = startTimestamp;
        if (effectiveTimestamp != null && effectiveTimestamp.longValue() == NOW_SENTINEL) {
            effectiveTimestamp = System.currentTimeMillis();
        }

        List<DatasetRecord> expectedRecords = services().datasetIO().readDataset(datasetFile);
        AssertionResult result = services().assertService().assertDataset(
                context, expectedRecords, topic, strict, effectiveTimestamp, timeoutMs, isVerbose());

        if (result.passed()) {
            out().println("PASS: Matched " + result.matchedCount() + "/" + result.expectedCount() + " record(s).");
            if (isVerbose()) {
                for (String detail : result.details()) {
                    out().println("  - " + detail);
                }
            }
            return 0;
        }

        err().println("FAIL: Matched " + result.matchedCount() + "/" + result.expectedCount() + " record(s).");
        for (String unmatched : result.unmatchedDescriptions()) {
            err().println("  - " + unmatched);
        }
        return 1;
    }
}
