package io.kafkagen.cli;

import io.kafkagen.avro.DefaultAvroJsonSupport;
import io.kafkagen.avro.DefaultAvroRandomSupport;
import io.kafkagen.avro.DefaultSampleSupport;
import io.kafkagen.config.DefaultConfigManager;
import io.kafkagen.data.DefaultDatasetIO;
import io.kafkagen.data.DefaultScenarioLoader;
import io.kafkagen.data.DefaultTemplateRenderer;
import io.kafkagen.kafka.DefaultAssertService;
import io.kafkagen.kafka.DefaultDatasetExportService;
import io.kafkagen.kafka.DefaultProducerService;
import io.kafkagen.schema.DefaultSchemaService;
import io.kafkagen.service.AssertService;
import io.kafkagen.service.AvroJsonSupport;
import io.kafkagen.service.AvroRandomSupport;
import io.kafkagen.service.ConfigManager;
import io.kafkagen.service.DatasetExportService;
import io.kafkagen.service.DatasetIO;
import io.kafkagen.service.ProducerService;
import io.kafkagen.service.SampleSupport;
import io.kafkagen.service.ScenarioLoader;
import io.kafkagen.service.SchemaService;
import io.kafkagen.service.TemplateRenderer;

import java.util.Objects;

/**
 * Dependency bundle injected into CLI subcommands so production wiring and unit tests
 * share the same Picocli command graph.
 */
public record ServiceBundle(
        ConfigManager configManager,
        DatasetIO datasetIO,
        ScenarioLoader scenarioLoader,
        TemplateRenderer templateRenderer,
        SchemaService schemaService,
        AvroJsonSupport avroJsonSupport,
        AvroRandomSupport avroRandomSupport,
        SampleSupport sampleSupport,
        ProducerService producerService,
        AssertService assertService,
        DatasetExportService datasetExportService
) {
    public ServiceBundle {
        Objects.requireNonNull(configManager, "configManager must not be null");
        Objects.requireNonNull(datasetIO, "datasetIO must not be null");
        Objects.requireNonNull(scenarioLoader, "scenarioLoader must not be null");
        Objects.requireNonNull(templateRenderer, "templateRenderer must not be null");
        Objects.requireNonNull(schemaService, "schemaService must not be null");
        Objects.requireNonNull(avroJsonSupport, "avroJsonSupport must not be null");
        Objects.requireNonNull(avroRandomSupport, "avroRandomSupport must not be null");
        Objects.requireNonNull(sampleSupport, "sampleSupport must not be null");
        Objects.requireNonNull(producerService, "producerService must not be null");
        Objects.requireNonNull(assertService, "assertService must not be null");
        Objects.requireNonNull(datasetExportService, "datasetExportService must not be null");
    }

    /**
     * Constructs the default production service graph.
     */
    public static ServiceBundle defaults() {
        ConfigManager configManager = new DefaultConfigManager();
        DatasetIO datasetIO = new DefaultDatasetIO();
        ScenarioLoader scenarioLoader = new DefaultScenarioLoader();
        TemplateRenderer templateRenderer = new DefaultTemplateRenderer();
        SchemaService schemaService = new DefaultSchemaService();
        AvroJsonSupport avroJsonSupport = new DefaultAvroJsonSupport();
        AvroRandomSupport avroRandomSupport = new DefaultAvroRandomSupport();
        SampleSupport sampleSupport = new DefaultSampleSupport(schemaService, avroJsonSupport, avroRandomSupport);
        ProducerService producerService = new DefaultProducerService(schemaService, avroJsonSupport);
        AssertService assertService = new DefaultAssertService(schemaService, avroJsonSupport);
        DatasetExportService datasetExportService = new DefaultDatasetExportService(schemaService, avroJsonSupport);
        return new ServiceBundle(
                configManager,
                datasetIO,
                scenarioLoader,
                templateRenderer,
                schemaService,
                avroJsonSupport,
                avroRandomSupport,
                sampleSupport,
                producerService,
                assertService,
                datasetExportService
        );
    }
}
