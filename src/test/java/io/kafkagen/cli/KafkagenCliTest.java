package io.kafkagen.cli;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.kafkagen.KafkagenApp;
import io.kafkagen.model.AssertionResult;
import io.kafkagen.model.DatasetRecord;
import io.kafkagen.model.KafkagenConfig;
import io.kafkagen.model.KafkagenContext;
import io.kafkagen.model.LoadedScenario;
import io.kafkagen.model.OffsetSpec;
import io.kafkagen.model.OutputFormat;
import io.kafkagen.model.Scenario;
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
import org.apache.avro.Schema;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;
import picocli.CommandLine;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class KafkagenCliTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private ConfigManager configManager;
    private DatasetIO datasetIO;
    private ScenarioLoader scenarioLoader;
    private TemplateRenderer templateRenderer;
    private SchemaService schemaService;
    private AvroJsonSupport avroJsonSupport;
    private AvroRandomSupport avroRandomSupport;
    private SampleSupport sampleSupport;
    private ProducerService producerService;
    private AssertService assertService;
    private DatasetExportService datasetExportService;
    private KafkagenContext activeContext;
    private ServiceBundle bundle;

    @BeforeEach
    void setUp() {
        configManager = mock(ConfigManager.class);
        datasetIO = mock(DatasetIO.class);
        scenarioLoader = mock(ScenarioLoader.class);
        templateRenderer = mock(TemplateRenderer.class);
        schemaService = mock(SchemaService.class);
        avroJsonSupport = mock(AvroJsonSupport.class);
        avroRandomSupport = mock(AvroRandomSupport.class);
        sampleSupport = mock(SampleSupport.class);
        producerService = mock(ProducerService.class);
        assertService = mock(AssertService.class);
        datasetExportService = mock(DatasetExportService.class);

        activeContext = new KafkagenContext(
                "localhost:9092", null, null, null, Map.of(), "http://localhost:8081", Map.of(), null);
        when(configManager.getActiveContext()).thenReturn(activeContext);

        bundle = new ServiceBundle(
                configManager, datasetIO, scenarioLoader, templateRenderer, schemaService,
                avroJsonSupport, avroRandomSupport, sampleSupport,
                producerService, assertService, datasetExportService
        );
    }

    private record ExecResult(int exitCode, String out, String err) {
    }

    private ExecResult run(String... args) {
        StringWriter out = new StringWriter();
        StringWriter err = new StringWriter();
        CommandLine cmd = KafkagenApp.createCommandLine(bundle);
        cmd.setOut(new PrintWriter(out, true));
        cmd.setErr(new PrintWriter(err, true));
        int code = cmd.execute(args);
        return new ExecResult(code, out.toString(), err.toString());
    }

    @Test
    void helpAndVersionAndUsageErrors() {
        ExecResult help = run("--help");
        assertEquals(0, help.exitCode());
        assertTrue(help.out().contains("kafkagen"));

        ExecResult version = run("--version");
        assertEquals(0, version.exitCode());
        assertTrue(version.out().contains("1.0.0"));

        ExecResult unknown = run("bogus-command");
        assertEquals(2, unknown.exitCode());

        ExecResult bare = run();
        assertEquals(2, bare.exitCode());
    }

    @Test
    void configSubcommandActions() {
        when(configManager.getContexts()).thenReturn(List.of(
                new KafkagenConfig.NamedContext("dev", activeContext),
                new KafkagenConfig.NamedContext("prod", activeContext)
        ));
        when(configManager.getCurrentContextName()).thenReturn("prod");

        ExecResult list = run("config", "get-contexts");
        assertEquals(0, list.exitCode());
        assertTrue(list.out().contains("  dev"));
        assertTrue(list.out().contains("* prod"));

        ExecResult current = run("config", "current-context");
        assertEquals(0, current.exitCode());
        assertEquals("prod", current.out().trim());

        ExecResult switched = run("config", "use-context", "dev");
        assertEquals(0, switched.exitCode());
        verify(configManager).useContext("dev");

        ExecResult missingArg = run("config", "use-context");
        assertEquals(2, missingArg.exitCode());

        ExecResult badAction = run("config", "delete-context");
        assertEquals(2, badAction.exitCode());
    }

    @Test
    void produceCommandPassesFlagsAndTopic() {
        Path file = Path.of("data.yaml");
        List<DatasetRecord> records = List.of(
                new DatasetRecord(null, MAPPER.createObjectNode(), MAPPER.createObjectNode(), Map.of(), null, null, null, null));
        when(datasetIO.readDataset(file)).thenReturn(records);

        ExecResult result = run("-v", "produce", "-f", "data.yaml", "--key-version=2", "--value-version=3", "--plain", "orders");
        assertEquals(0, result.exitCode());
        verify(producerService).produce(activeContext, records, "orders", 2, 3, true, 0L, true);
        assertTrue(result.out().contains("Produced 1 record(s)."));
    }

    @Test
    void playCommandDispatchesAllThreeScenarioTypes() {
        Path root = Path.of("scenarios");
        LoadedScenario datasetScenario = new LoadedScenario(
                root.resolve("1.yml"),
                new Scenario("v1", new Scenario.ScenarioMetadata("ds"),
                        new Scenario.ScenarioSpec("t1", 100L, "d.yaml", null, Map.of(), null, null)));
        LoadedScenario templateScenario = new LoadedScenario(
                root.resolve("2.yml"),
                new Scenario("v1", new Scenario.ScenarioMetadata("tpl"),
                        new Scenario.ScenarioSpec("t2", 200L, null, "tpl.json",
                                Map.of("k1", Map.of("name", "Ada")), null, null)));
        LoadedScenario avroScenario = new LoadedScenario(
                root.resolve("3.yml"),
                new Scenario("v1", new Scenario.ScenarioMetadata("avro"),
                        new Scenario.ScenarioSpec("t3", 300L, null, null, Map.of(), "u.avsc", 5)));

        when(scenarioLoader.loadScenarios(root)).thenReturn(List.of(datasetScenario, templateScenario, avroScenario));
        when(scenarioLoader.resolveRelativePath(datasetScenario, "d.yaml")).thenReturn(root.resolve("d.yaml"));
        when(scenarioLoader.resolveRelativePath(templateScenario, "tpl.json")).thenReturn(root.resolve("tpl.json"));
        when(scenarioLoader.resolveRelativePath(avroScenario, "u.avsc")).thenReturn(root.resolve("u.avsc"));

        List<DatasetRecord> dsRecs = List.of();
        List<DatasetRecord> tplRecs = List.of();
        Schema schema = Schema.create(Schema.Type.STRING);
        List<Object> generated = List.of("a", "b");

        when(datasetIO.readDataset(root.resolve("d.yaml"))).thenReturn(dsRecs);
        when(templateRenderer.render(root.resolve("tpl.json"), templateScenario.scenario().spec().variables(), "t2"))
                .thenReturn(tplRecs);
        when(avroJsonSupport.parseAvroSchema(root.resolve("u.avsc"))).thenReturn(schema);
        when(avroRandomSupport.generateRandom(schema, 5, "t3")).thenReturn(generated);

        ExecResult result = run("play", "-f", "scenarios");
        assertEquals(0, result.exitCode());
        verify(producerService).produce(activeContext, dsRecs, "t1", null, null, false, 100L, false);
        verify(producerService).produce(activeContext, tplRecs, "t2", null, null, false, 200L, false);
        verify(producerService).produceAvroRecords(activeContext, "t3", schema, generated, 300L, false);
    }

    @Test
    void assertCommandHandlesPassAndFailAndPlainFlag() {
        Path expectedFile = Path.of("expected.json");
        List<DatasetRecord> expected = List.of();
        when(datasetIO.readDataset(expectedFile)).thenReturn(expected);
        when(assertService.assertDataset(any(), eq(expected), eq("orders"), eq(true), eq(1234L), eq(5000L), eq(false)))
                .thenReturn(AssertionResult.pass(1, List.of("ok")));

        ExecResult pass = run("assert", "-f", "expected.json", "-s", "-t=1234", "--timeout=5000", "--plain", "orders");
        assertEquals(0, pass.exitCode());
        assertTrue(pass.out().contains("PASS"));

        ArgumentCaptor<KafkagenContext> ctxCaptor = ArgumentCaptor.forClass(KafkagenContext.class);
        verify(assertService).assertDataset(ctxCaptor.capture(), eq(expected), eq("orders"), eq(true), eq(1234L), eq(5000L), eq(false));
        assertFalse(ctxCaptor.getValue().hasRegistry());
        assertNull(ctxCaptor.getValue().registryUrl());

        when(assertService.assertDataset(any(), eq(expected), eq("orders"), eq(false), eq(null), eq(10000L), eq(false)))
                .thenReturn(AssertionResult.fail(1, 0, List.of("value.id: expected 1, got 2"), List.of()));

        ExecResult fail = run("assert", "-f", "expected.json", "orders");
        assertEquals(1, fail.exitCode(), "err=" + fail.err() + " out=" + fail.out());
        assertTrue(fail.err().contains("FAIL"), "err=" + fail.err() + " out=" + fail.out());
        assertTrue(fail.err().contains("value.id"), "err=" + fail.err() + " out=" + fail.out());
    }

    @Test
    void datasetCommandParsesOffsetsCompactFormatPrettyAndSave() {
        Path savePath = Path.of("out.yaml");
        List<DatasetRecord> exported = List.of();
        when(datasetExportService.exportDataset(any(), eq("events"), any(), eq("k1"), eq(true), eq(true), eq(true), eq(false)))
                .thenReturn(exported);

        ExecResult result = run(
                "dataset", "-c", "-p", "-f", "yaml", "-k", "k1", "--plain",
                "-o", "0=0-10", "-o", "1=8,10", "-o", "2=3", "-o", "3",
                "-s", "out.yaml", "events");
        assertEquals(0, result.exitCode());

        @SuppressWarnings("unchecked")
        ArgumentCaptor<List<OffsetSpec>> offsetCaptor = ArgumentCaptor.forClass(List.class);
        verify(datasetExportService).exportDataset(
                eq(activeContext), eq("events"), offsetCaptor.capture(), eq("k1"), eq(true), eq(true), eq(true), eq(false));
        List<OffsetSpec> parsed = offsetCaptor.getValue();
        assertEquals(4, parsed.size());
        assertEquals(OffsetSpec.OffsetMode.RANGE, parsed.get(0).mode());
        assertEquals(OffsetSpec.OffsetMode.LIST, parsed.get(1).mode());
        assertEquals(OffsetSpec.OffsetMode.SINGLE, parsed.get(2).mode());
        assertEquals(OffsetSpec.OffsetMode.ALL, parsed.get(3).mode());

        verify(datasetIO).writeDatasetToFile(exported, savePath, OutputFormat.YAML, true);
    }

    @Test
    void sampleCommandPrintsAndSaves(@TempDir Path tempDir) throws Exception {
        when(sampleSupport.generateSample(activeContext, "users", OutputFormat.YAML, true, true, true))
                .thenReturn("- key: sample\n");

        ExecResult printed = run("sample", "-d", "-p", "-f", "yaml", "--plain", "users");
        assertEquals(0, printed.exitCode());
        assertTrue(printed.out().contains("key: sample"));

        Path saveFile = tempDir.resolve("sub/sample.yaml");
        ExecResult saved = run("sample", "-d", "-p", "-f", "yaml", "--plain", "-s", saveFile.toString(), "users");
        assertEquals(0, saved.exitCode());
        assertEquals("- key: sample\n", Files.readString(saveFile));
    }
}
