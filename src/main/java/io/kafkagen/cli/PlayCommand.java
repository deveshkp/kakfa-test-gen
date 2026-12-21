package io.kafkagen.cli;

import io.kafkagen.model.DatasetRecord;
import io.kafkagen.model.KafkagenContext;
import io.kafkagen.model.KafkagenException;
import io.kafkagen.model.LoadedScenario;
import io.kafkagen.model.Scenario;
import org.apache.avro.Schema;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;

import java.nio.file.Path;
import java.util.List;
import java.util.concurrent.Callable;

/**
 * Plays one or more YAML scenario definitions from a file or directory.
 */
@Command(
        name = "play",
        mixinStandardHelpOptions = true,
        description = "Execute YAML scenario files (datasets, templates, or random Avro generation)."
)
public class PlayCommand extends BaseCommand implements Callable<Integer> {

    @Option(names = {"-f", "--file"}, required = true, paramLabel = "<file>",
            description = "Path to a scenario YAML file or directory containing scenario YAML files.")
    private Path fileOrDir;

    @Option(names = {"--plain"}, description = "Force plain JSON/String serialization without Schema Registry.")
    private boolean plain;

    @Override
    public Integer call() {
        KafkagenContext context = activeContext();
        List<LoadedScenario> scenarios = services().scenarioLoader().loadScenarios(fileOrDir);
        for (int i = 0; i < scenarios.size(); i++) {
            LoadedScenario loaded = scenarios.get(i);
            Scenario scenario = loaded.scenario();
            Scenario.ScenarioSpec spec = scenario == null ? null : scenario.spec();
            if (spec == null) {
                throw new KafkagenException(2, "Scenario #" + i + " in '" + loaded.sourceFile()
                        + "' is missing required 'spec' block.");
            }
            long maxInterval = spec.maxInterval() != null ? spec.maxInterval() : 0L;
            if (isVerbose()) {
                String desc = (scenario.metadata() != null && scenario.metadata().description() != null)
                        ? scenario.metadata().description()
                        : loaded.sourceFile().getFileName().toString();
                err().println("[verbose] Playing scenario #" + i + ": " + desc);
            }

            if (isNonBlank(spec.datasetFile())) {
                Path datasetPath = services().scenarioLoader().resolveRelativePath(loaded, spec.datasetFile());
                List<DatasetRecord> records = services().datasetIO().readDataset(datasetPath);
                services().producerService().produce(
                        context, records, spec.topic(), null, null, plain, maxInterval, isVerbose());
                out().println("Played dataset scenario '" + spec.datasetFile() + "' (" + records.size() + " record(s)).");
            } else if (isNonBlank(spec.templateFile())) {
                Path templatePath = services().scenarioLoader().resolveRelativePath(loaded, spec.templateFile());
                List<DatasetRecord> records = services().templateRenderer().render(
                        templatePath, spec.variables(), spec.topic());
                services().producerService().produce(
                        context, records, spec.topic(), null, null, plain, maxInterval, isVerbose());
                out().println("Played template scenario '" + spec.templateFile()
                        + "' (" + records.size() + " record(s)).");
            } else if (isNonBlank(spec.avroFile())) {
                int iterations = spec.iterations() != null ? spec.iterations() : 1;
                if (iterations <= 0) {
                    throw new KafkagenException(2, "Scenario 'iterations' must be > 0 for avroFile '"
                            + spec.avroFile() + "'.");
                }
                Path avroPath = services().scenarioLoader().resolveRelativePath(loaded, spec.avroFile());
                Schema schema = services().avroJsonSupport().parseAvroSchema(avroPath);
                List<Object> generated = services().avroRandomSupport().generateRandom(schema, iterations, spec.topic());
                services().producerService().produceAvroRecords(
                        context, spec.topic(), schema, generated, maxInterval, isVerbose());
                out().println("Played Avro scenario '" + spec.avroFile()
                        + "' (" + generated.size() + " record(s)).");
            } else {
                throw new KafkagenException(
                        2,
                        "Scenario #" + i + " in '" + loaded.sourceFile()
                                + "' must specify one of: datasetFile, templateFile, or avroFile.");
            }
        }
        return 0;
    }

    private static boolean isNonBlank(String value) {
        return value != null && !value.isBlank();
    }
}
