package io.kafkagen.cli;

import io.kafkagen.model.KafkagenContext;
import io.kafkagen.model.KafkagenException;
import io.kafkagen.model.OutputFormat;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.Callable;

/**
 * Generates sample JSON or YAML dataset skeletons from a topic's schemas.
 */
@Command(
        name = "sample",
        mixinStandardHelpOptions = true,
        description = "Generate a sample JSON or YAML dataset from a topic's registered schemas."
)
public class SampleCommand extends BaseCommand implements Callable<Integer> {

    @Option(names = {"-d", "--doc"}, description = "Include schema documentation comments (JSON output).")
    private boolean doc;

    @Option(names = {"-f", "--format"}, defaultValue = "json", paramLabel = "<format>",
            description = "Output format: json or yaml (default: ${DEFAULT-VALUE}).")
    private String format;

    @Option(names = {"-p", "--pretty"}, description = "Include Avro union type specification wrapper.")
    private boolean pretty;

    @Option(names = {"-s", "--save"}, paramLabel = "<file>", description = "Save sample output to a file.")
    private Path saveFile;

    @Option(names = {"--plain"}, description = "Skip Schema Registry lookup and emit a plain JSON sample.")
    private boolean plain;

    @Parameters(index = "0", paramLabel = "<topic>", description = "Target Kafka topic name.")
    private String topic;

    @Override
    public Integer call() {
        OutputFormat outputFormat = OutputFormat.fromString(format);
        KafkagenContext context = activeContext();
        String sample = services().sampleSupport().generateSample(context, topic, outputFormat, doc, pretty, plain);

        if (saveFile != null) {
            writeTextFile(saveFile, sample);
            out().println("Sample saved to " + saveFile);
        } else {
            out().println(sample);
        }
        return 0;
    }

    private static void writeTextFile(Path target, String content) {
        try {
            Path parent = target.toAbsolutePath().getParent();
            if (parent != null) {
                Files.createDirectories(parent);
            }
            Files.writeString(target, content, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new KafkagenException("Failed to write sample file '" + target + "': " + e.getMessage(), e);
        }
    }
}
