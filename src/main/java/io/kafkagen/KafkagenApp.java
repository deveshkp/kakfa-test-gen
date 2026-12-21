package io.kafkagen;

import io.kafkagen.cli.AssertCommand;
import io.kafkagen.cli.ConfigCommand;
import io.kafkagen.cli.DatasetCommand;
import io.kafkagen.cli.PlayCommand;
import io.kafkagen.cli.ProduceCommand;
import io.kafkagen.cli.SampleCommand;
import io.kafkagen.cli.ServiceBundle;
import io.kafkagen.model.KafkagenException;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.ScopeType;

import java.util.Objects;
import java.util.concurrent.Callable;

/**
 * Main Picocli entry point for the {@code kafkagen} CLI.
 */
@Command(
        name = "kafkagen",
        version = "1.0.0",
        mixinStandardHelpOptions = true,
        description = "Generate, play back, export, and assert Kafka test datasets.",
        subcommands = {
                ConfigCommand.class,
                SampleCommand.class,
                ProduceCommand.class,
                PlayCommand.class,
                AssertCommand.class,
                DatasetCommand.class
        }
)
public class KafkagenApp implements Callable<Integer> {

    private final ServiceBundle services;

    @Option(
            names = {"-v", "--verbose"},
            scope = ScopeType.INHERIT,
            description = "Enable verbose diagnostic output."
    )
    private boolean verbose;

    @CommandLine.Spec
    private CommandLine.Model.CommandSpec spec;

    public KafkagenApp() {
        this(ServiceBundle.defaults());
    }

    public KafkagenApp(ServiceBundle services) {
        this.services = Objects.requireNonNull(services, "services must not be null");
    }

    public ServiceBundle getServices() {
        return services;
    }

    public boolean isVerbose() {
        return verbose;
    }

    @Override
    public Integer call() {
        spec.commandLine().usage(spec.commandLine().getErr());
        return 2;
    }

    /**
     * Builds a configured Picocli {@link CommandLine} using the default production services.
     */
    public static CommandLine createCommandLine() {
        return createCommandLine(ServiceBundle.defaults());
    }

    /**
     * Builds a configured Picocli {@link CommandLine} with injected services (used by tests).
     */
    public static CommandLine createCommandLine(ServiceBundle services) {
        KafkagenApp app = new KafkagenApp(services);
        CommandLine cmd = new CommandLine(app);
        cmd.setExecutionExceptionHandler((ex, commandLine, parseResult) -> {
            int exitCode = 1;
            if (ex instanceof KafkagenException ke) {
                exitCode = ke.getExitCode();
                commandLine.getErr().println(ke.getMessage());
            } else {
                String message = ex.getMessage() != null ? ex.getMessage() : ex.getClass().getSimpleName();
                commandLine.getErr().println("Error: " + message);
            }
            if (app.isVerbose()) {
                ex.printStackTrace(commandLine.getErr());
            }
            return exitCode;
        });
        return cmd;
    }

    public static void main(String[] args) {
        configureSimpleLogger(args);
        int exitCode = createCommandLine().execute(args);
        System.exit(exitCode);
    }

    private static void configureSimpleLogger(String[] args) {
        if (System.getProperty("org.slf4j.simpleLogger.defaultLogLevel") != null) {
            return;
        }
        boolean verboseFlag = false;
        if (args != null) {
            for (String arg : args) {
                if ("-v".equals(arg) || "--verbose".equals(arg)) {
                    verboseFlag = true;
                    break;
                }
            }
        }
        System.setProperty("org.slf4j.simpleLogger.defaultLogLevel", verboseFlag ? "debug" : "warn");
    }
}
