package io.kafkagen.cli;

import io.kafkagen.model.KafkagenConfig;
import io.kafkagen.model.KafkagenException;
import picocli.CommandLine.Command;
import picocli.CommandLine.Parameters;

import java.util.List;
import java.util.concurrent.Callable;

/**
 * Manages named kafkagen configuration contexts ({@code get-contexts}, {@code current-context}, {@code use-context}).
 */
@Command(
        name = "config",
        mixinStandardHelpOptions = true,
        description = "Inspect or switch active kafkagen configuration contexts."
)
public class ConfigCommand extends BaseCommand implements Callable<Integer> {

    @Parameters(
            index = "0",
            paramLabel = "<action>",
            description = "Action to perform: get-contexts, current-context, or use-context."
    )
    private String action;

    @Parameters(
            index = "1",
            arity = "0..1",
            paramLabel = "<context>",
            description = "Target context name (required for use-context)."
    )
    private String contextName;

    @Override
    public Integer call() {
        switch (action) {
            case "get-contexts" -> {
                List<KafkagenConfig.NamedContext> contexts = services().configManager().getContexts();
                String current = services().configManager().getCurrentContextName();
                if (contexts.isEmpty()) {
                    out().println("No contexts configured.");
                    return 0;
                }
                for (KafkagenConfig.NamedContext entry : contexts) {
                    String marker = entry.name() != null && entry.name().equals(current) ? "* " : "  ";
                    out().println(marker + entry.name());
                }
                return 0;
            }
            case "current-context" -> {
                String current = services().configManager().getCurrentContextName();
                if (current == null || current.isBlank()) {
                    throw new KafkagenException("No current context is configured.");
                }
                out().println(current);
                return 0;
            }
            case "use-context" -> {
                if (contextName == null || contextName.isBlank()) {
                    throw new KafkagenException(2, "Context name is required for 'use-context'.");
                }
                services().configManager().useContext(contextName);
                out().println("Switched to context \"" + contextName + "\".");
                return 0;
            }
            default -> throw new KafkagenException(
                    2,
                    "Unknown config action '" + action
                            + "'. Expected one of: get-contexts, current-context, use-context.");
        }
    }
}
