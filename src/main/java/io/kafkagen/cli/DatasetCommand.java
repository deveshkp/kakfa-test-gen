package io.kafkagen.cli;

import io.kafkagen.model.DatasetRecord;
import io.kafkagen.model.KafkagenContext;
import io.kafkagen.model.OffsetSpec;
import io.kafkagen.model.OutputFormat;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;

/**
 * Exports Kafka topic records into a JSON or YAML dataset file or stdout.
 */
@Command(
        name = "dataset",
        mixinStandardHelpOptions = true,
        description = "Export Kafka topic records as a JSON or YAML dataset."
)
public class DatasetCommand extends BaseCommand implements Callable<Integer> {

    @Option(names = {"-c", "--compact"}, description = "Keep only the latest record per key and drop tombstones.")
    private boolean compact;

    @Option(names = {"-f", "--format"}, defaultValue = "json", paramLabel = "<format>",
            description = "Output format: json or yaml (default: ${DEFAULT-VALUE}).")
    private String format;

    @Option(names = {"-k", "--key"}, paramLabel = "<key>", description = "Filter exported records by exact key.")
    private String keyFilter;

    @Option(names = {"-o", "--offset"}, paramLabel = "<spec>",
            description = "Partition/offset selector (e.g. 0=0-10, 1=8,10, 2=3, 3). Repeatable.")
    private List<String> rawOffsets = new ArrayList<>();

    @Option(names = {"-p", "--pretty"}, description = "Include Avro union type wrappers and pretty-print JSON.")
    private boolean pretty;

    @Option(names = {"-s", "--save"}, paramLabel = "<file>", description = "Save exported dataset to a file.")
    private Path saveFile;

    @Option(names = {"--plain"}, description = "Force plain JSON/String deserialization without Schema Registry.")
    private boolean plain;

    @Parameters(index = "0", paramLabel = "<topic>", description = "Kafka topic to export.")
    private String topic;

    @Override
    public Integer call() {
        OutputFormat outputFormat = OutputFormat.fromString(format);
        List<OffsetSpec> parsedOffsets = parseOffsetSpecs(rawOffsets);
        KafkagenContext context = activeContext();

        List<DatasetRecord> records = services().datasetExportService().exportDataset(
                context, topic, parsedOffsets, keyFilter, compact, pretty, plain, isVerbose());

        if (saveFile != null) {
            services().datasetIO().writeDatasetToFile(records, saveFile, outputFormat, pretty);
            out().println("Exported " + records.size() + " record(s) to " + saveFile);
        } else {
            out().println(services().datasetIO().writeDataset(records, outputFormat, pretty));
        }
        return 0;
    }

    static List<OffsetSpec> parseOffsetSpecs(List<String> rawSpecs) {
        if (rawSpecs == null || rawSpecs.isEmpty()) {
            return List.of();
        }
        List<OffsetSpec> parsed = new ArrayList<>();
        for (String raw : rawSpecs) {
            if (raw == null || raw.isBlank()) {
                continue;
            }
            for (String token : raw.trim().split("\\s+")) {
                if (!token.isBlank()) {
                    parsed.add(OffsetSpec.parse(token));
                }
            }
        }
        return parsed;
    }
}
