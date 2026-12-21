package io.kafkagen.cli;

import io.kafkagen.KafkagenApp;
import io.kafkagen.model.KafkagenContext;
import picocli.CommandLine.Model.CommandSpec;
import picocli.CommandLine.ParentCommand;
import picocli.CommandLine.Spec;

import java.io.PrintWriter;

/**
 * Shared parent-access and helper methods for CLI subcommands.
 */
abstract class BaseCommand {

    @ParentCommand
    protected KafkagenApp root;

    @Spec
    protected CommandSpec spec;

    protected ServiceBundle services() {
        return root.getServices();
    }

    protected boolean isVerbose() {
        return root != null && root.isVerbose();
    }

    protected PrintWriter out() {
        return spec.commandLine().getOut();
    }

    protected PrintWriter err() {
        return spec.commandLine().getErr();
    }

    protected KafkagenContext activeContext() {
        return services().configManager().getActiveContext();
    }

    protected static KafkagenContext withoutRegistry(KafkagenContext context) {
        if (context == null || !context.hasRegistry()) {
            return context;
        }
        return new KafkagenContext(
                context.bootstrapServers(),
                context.securityProtocol(),
                context.saslMechanism(),
                context.saslJaasConfig(),
                context.kafkaProperties(),
                null,
                context.registryProperties(),
                context.groupIdPrefix()
        );
    }
}
