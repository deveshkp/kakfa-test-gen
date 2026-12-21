package io.kafkagen.data;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.NullNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.fasterxml.jackson.databind.node.TextNode;
import com.fasterxml.jackson.dataformat.yaml.YAMLMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import io.kafkagen.model.DatasetRecord;
import io.kafkagen.model.KafkagenException;
import io.kafkagen.model.OutputFormat;
import io.kafkagen.service.TemplateRenderer;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Default AST-based {@link TemplateRenderer} supporting JSON and YAML templates (single object or
 * array of objects) with exact typed substitution for {@code "${var}"} values and safe inline
 * interpolation for embedded {@code ${var}} placeholders.
 */
public class DefaultTemplateRenderer implements TemplateRenderer {

    private static final Pattern PLACEHOLDER_PATTERN = Pattern.compile("\\$\\{([^}]+)}");

    private final ObjectMapper jsonMapper;
    private final ObjectMapper yamlMapper;

    public DefaultTemplateRenderer() {
        this.jsonMapper = JsonMapper.builder()
                .addModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                .build();
        this.yamlMapper = YAMLMapper.builder()
                .addModule(new JavaTimeModule())
                .disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS)
                .build();
    }

    @Override
    public List<DatasetRecord> render(
            Path templateFile,
            Map<String, Map<String, Object>> variables,
            String defaultTopic
    ) {
        if (templateFile == null) {
            throw new KafkagenException("Template file path must not be null.");
        }
        if (!Files.exists(templateFile) || !Files.isRegularFile(templateFile)) {
            throw new KafkagenException("Template file not found: " + templateFile);
        }
        if (variables == null || variables.isEmpty()) {
            return List.of();
        }

        List<JsonNode> templateNodes = parseTemplateRecords(templateFile);
        List<DatasetRecord> renderedRecords = new ArrayList<>(variables.size() * templateNodes.size());

        for (Map.Entry<String, Map<String, Object>> entry : variables.entrySet()) {
            String entryKey = entry.getKey();
            Map<String, Object> entryVars = entry.getValue() == null ? Map.of() : entry.getValue();

            for (int i = 0; i < templateNodes.size(); i++) {
                JsonNode substituted = substituteNode(templateNodes.get(i), entryVars, entryKey, templateFile);
                try {
                    DatasetRecord record = jsonMapper.treeToValue(substituted, DatasetRecord.class);
                    renderedRecords.add(record.withDefaultTopic(defaultTopic));
                } catch (IOException e) {
                    throw new KafkagenException(
                            "Failed to convert rendered template '" + templateFile + "' (entry '" + entryKey
                                    + "', item " + i + ") into a dataset record: " + e.getMessage(),
                            e
                    );
                }
            }
        }

        return renderedRecords;
    }

    private List<JsonNode> parseTemplateRecords(Path templateFile) {
        final String content;
        try {
            content = Files.readString(templateFile, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new KafkagenException("Failed to read template file '" + templateFile + "': " + e.getMessage(), e);
        }
        if (content.isBlank()) {
            throw new KafkagenException("Template file is empty: " + templateFile);
        }

        OutputFormat format = DefaultDatasetIO.detectFormat(templateFile, content);
        ObjectMapper mapper = format == OutputFormat.YAML ? yamlMapper : jsonMapper;

        final JsonNode root;
        try {
            root = mapper.readTree(content);
        } catch (IOException e) {
            throw new KafkagenException(
                    "Failed to parse template file '" + templateFile + "': " + e.getMessage(), e
            );
        }

        if (root == null || root.isNull() || root.isMissingNode()) {
            throw new KafkagenException("Template file is empty: " + templateFile);
        }
        if (root.isObject()) {
            return List.of(root);
        }
        if (root.isArray()) {
            List<JsonNode> nodes = new ArrayList<>(root.size());
            for (int i = 0; i < root.size(); i++) {
                JsonNode element = root.get(i);
                if (element == null || !element.isObject()) {
                    throw new KafkagenException(
                            "Template array in '" + templateFile + "' must contain only objects; element at index "
                                    + i + " is " + (element == null ? "null" : element.getNodeType()) + "."
                    );
                }
                nodes.add(element);
            }
            return nodes;
        }
        throw new KafkagenException(
                "Template file '" + templateFile + "' must contain a JSON/YAML object or array of objects."
        );
    }

    private JsonNode substituteNode(
            JsonNode node,
            Map<String, Object> vars,
            String entryKey,
            Path templateFile
    ) {
        if (node == null || node.isNull() || node.isMissingNode()) {
            return NullNode.getInstance();
        }
        if (node.isTextual()) {
            return substituteTextNode(node.asText(), vars, entryKey, templateFile);
        }
        if (node.isObject()) {
            ObjectNode result = jsonMapper.createObjectNode();
            Iterator<Map.Entry<String, JsonNode>> fields = node.fields();
            while (fields.hasNext()) {
                Map.Entry<String, JsonNode> field = fields.next();
                String key = interpolateString(field.getKey(), vars, entryKey, templateFile);
                JsonNode value = substituteNode(field.getValue(), vars, entryKey, templateFile);
                result.set(key, value);
            }
            return result;
        }
        if (node.isArray()) {
            ArrayNode result = jsonMapper.createArrayNode();
            for (JsonNode element : node) {
                result.add(substituteNode(element, vars, entryKey, templateFile));
            }
            return result;
        }
        return node.deepCopy();
    }

    private JsonNode substituteTextNode(
            String text,
            Map<String, Object> vars,
            String entryKey,
            Path templateFile
    ) {
        Matcher matcher = PLACEHOLDER_PATTERN.matcher(text);
        if (matcher.matches()) {
            String varName = matcher.group(1);
            Object value = requireVariable(vars, varName, entryKey, templateFile);
            return value == null ? NullNode.getInstance() : jsonMapper.valueToTree(value);
        }
        return TextNode.valueOf(interpolateString(text, vars, entryKey, templateFile));
    }

    private String interpolateString(
            String text,
            Map<String, Object> vars,
            String entryKey,
            Path templateFile
    ) {
        Matcher matcher = PLACEHOLDER_PATTERN.matcher(text);
        if (!matcher.find()) {
            return text;
        }
        StringBuilder sb = new StringBuilder(text.length());
        do {
            String varName = matcher.group(1);
            Object value = requireVariable(vars, varName, entryKey, templateFile);
            String replacement = formatInlineValue(value, templateFile, entryKey, varName);
            matcher.appendReplacement(sb, Matcher.quoteReplacement(replacement));
        } while (matcher.find());
        matcher.appendTail(sb);
        return sb.toString();
    }

    private Object requireVariable(
            Map<String, Object> vars,
            String varName,
            String entryKey,
            Path templateFile
    ) {
        if (!vars.containsKey(varName)) {
            throw new KafkagenException(
                    "Missing template variable '" + varName + "' for entry '" + entryKey
                            + "' in template '" + templateFile + "'."
            );
        }
        return vars.get(varName);
    }

    private String formatInlineValue(Object value, Path templateFile, String entryKey, String varName) {
        if (value == null) {
            return "null";
        }
        if (value instanceof Map<?, ?> || value instanceof List<?> || value.getClass().isArray()) {
            try {
                return jsonMapper.writeValueAsString(value);
            } catch (IOException e) {
                throw new KafkagenException(
                        "Failed to format variable '" + varName + "' for entry '" + entryKey
                                + "' in template '" + templateFile + "': " + e.getMessage(),
                        e
                );
            }
        }
        return String.valueOf(value);
    }
}
