package io.kafkagen.cli;

import io.kafkagen.model.DatasetRecord;
import io.kafkagen.model.KafkagenContext;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.Callable;

/**
 * Produces records from a JSON or YAML dataset file to Kafka.
 */
@Command(
        name = "produce",
        mixinStandardHelpOptions = true,
        description = "Produce records from a JSON or YAML dataset file to Kafka."
)
public class ProduceCommand extends BaseCommand implements Callable<Integer> {

    @Option(names = {"-f", "--file"}, required = true, paramLabel = "<file>",
            description = "Path to the JSON or YAML dataset file.")
    private Path datasetFile;

    @Option(names = {"--key-version"}, paramLabel = "<v>",
            description = "Schema Registry subject version to use for keys (default: latest).")
    private Integer keyVersion;

    @Option(names = {"--value-version"}, paramLabel = "<v>",
            description = "Schema Registry subject version to use for values (default: latest).")
    private Integer valueVersion;

    @Option(names = {"--plain"}, description = "Force plain JSON/String serialization without Schema Registry.")
    private boolean plain;

    @Parameters(index = "0", arity = "0..1", paramLabel = "<topic>",
            description = "Default Kafka topic (optional if dataset records define 'topic').")
    private String topic;

    @Override
    public Integer call() {
        KafkagenContext context = activeContext();
        List<DatasetRecord> records = services().datasetIO().readDataset(datasetFile);
        services().producerService().produce(
                context, records, topic, keyVersion, valueVersion, plain, 0L, isVerbose());
        out().println("Produced " + records.size() + " record(s).");
        return 0;
    }
}
