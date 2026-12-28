package com.aiinterview.notification.support;

import static org.assertj.core.api.Assertions.assertThat;

import com.networknt.schema.InputFormat;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SchemaRegistryConfig;
import com.networknt.schema.SpecificationVersion;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * backend의 레포 간 계약(JSON Schema)으로 JSON 문서를 검증한다. 폴더는 {@code build.gradle}이 {@code contracts.dir}로 넘긴다.
 * 경로는 계약 폴더 기준 상대 경로다.
 */
public final class Contracts {

    public static final String REPORT_GENERATED = "events/report.generated.schema.json";
    public static final String USER_WITHDRAWN = "events/user.withdrawn.schema.json";
    public static final String SSE_CONNECTED = "rest/notifications/sse-connected.data.schema.json";
    public static final String SSE_REPORT_READY = "rest/notifications/sse-report-ready.data.schema.json";
    public static final String SSE_REPORT_FAILED = "rest/notifications/sse-report-failed.data.schema.json";
    public static final String REST_ERROR = "rest/common/error.response.schema.json";
    public static final String USER_CONTACT = "internal/users/contact.response.schema.json";

    private static final SchemaRegistry REGISTRY = SchemaRegistry.withDefaultDialect(
            SpecificationVersion.DRAFT_2020_12,
            builder -> builder.schemaRegistryConfig(
                    SchemaRegistryConfig.builder().formatAssertionsEnabled(true).build()));

    private Contracts() {}

    /** 문서가 계약에 맞지 않으면 위반 목록과 함께 실패한다. 맞으면 문서를 그대로 돌려준다. */
    public static String valid(String schemaPath, String json) {
        assertThat(REGISTRY.getSchema(read(schemaPath), InputFormat.JSON).validate(json, InputFormat.JSON))
                .as("계약 %s 위반. 문서: %s", schemaPath, json)
                .isEmpty();
        return json;
    }

    /** 계약 폴더의 파일(예시 등)을 읽는다. */
    public static String read(String path) {
        try {
            return Files.readString(Path.of(System.getProperty("contracts.dir"), path));
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
