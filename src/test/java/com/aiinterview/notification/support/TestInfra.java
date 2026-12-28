package com.aiinterview.notification.support;

import com.aiinterview.notification.NotificationApplication;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.util.HashMap;
import java.util.Map;
import java.util.stream.Stream;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.testcontainers.containers.Container.ExecResult;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.lifecycle.Startables;
import org.testcontainers.postgresql.PostgreSQLContainer;
import org.testcontainers.utility.DockerImageName;

/**
 * 테스트 JVM이 함께 쓰는 PostgreSQL·Kafka·Mailpit 컨테이너와 앱 실행 도우미.
 *
 * <p>Pod 2개를 확인하려고 {@code @SpringBootTest} 대신 앱을 직접 여러 번 띄운다. 설정은 배포할 때와 같은 환경변수 이름으로 넣는다. 이미지는 로컬
 * infra와 같다.
 */
public final class TestInfra {

    public static final DockerImageName KAFKA_IMAGE = DockerImageName.parse("apache/kafka:3.8.0");
    public static final String REPORT_GENERATED = "report.generated";
    public static final String USER_WITHDRAWN = "user.withdrawn";
    public static final String DLQ = "report.generated.dlq";
    public static final String CORS_ORIGIN = "http://localhost:5173";

    private static final String DB_PASSWORD = "test";
    private static final PostgreSQLContainer POSTGRES = new PostgreSQLContainer(
            DockerImageName.parse("pgvector/pgvector:pg17").asCompatibleSubstituteFor("postgres"));
    public static final KafkaContainer KAFKA = new KafkaContainer(KAFKA_IMAGE);
    private static final GenericContainer<?> MAILPIT = new GenericContainer<>("axllent/mailpit:v1.35.1")
            .withExposedPorts(1025, 8025)
            .waitingFor(Wait.forHttp("/readyz").forPort(8025));

    public static final HttpClient HTTP =
            HttpClient.newBuilder().version(HttpClient.Version.HTTP_1_1).build();

    static {
        Startables.deepStart(POSTGRES, KAFKA, MAILPIT).join();
        // 슈퍼유저가 아닌 DB 소유자 계정만으로 앱이 뜨는지도 함께 확인한다.
        psql("CREATE ROLE ai_interview_notification LOGIN NOSUPERUSER PASSWORD '" + DB_PASSWORD + "'");
        psql("CREATE DATABASE ai_interview_notification OWNER ai_interview_notification");
        createTopics(KAFKA, 3, REPORT_GENERATED, USER_WITHDRAWN, DLQ);
    }

    private TestInfra() {}

    /** @param args 기본값을 덮어쓸 설정 ({@code --이름=값}) */
    public static ConfigurableApplicationContext startApp(String... args) {
        return startApp(new SpringApplicationBuilder(NotificationApplication.class), args);
    }

    public static ConfigurableApplicationContext startApp(SpringApplicationBuilder builder, String... args) {
        // 같은 인자를 두 번 넘기면 값이 쉼표로 합쳐지므로 맵에서 덮어쓴다.
        Map<String, String> settings = new HashMap<>(Map.of(
                "--server.port", "0",
                "--DB_HOST", POSTGRES.getHost(),
                "--DB_PORT", POSTGRES.getMappedPort(5432).toString(),
                "--DB_PASSWORD", DB_PASSWORD,
                "--KAFKA_BOOTSTRAP_SERVERS", KAFKA.getBootstrapServers(),
                "--ACCOUNT_BASE_URL", AccountStub.SERVER.baseUrl(),
                "--CORS_ALLOWED_ORIGINS", CORS_ORIGIN,
                "--MAIL_HOST", MAILPIT.getHost(),
                "--MAIL_PORT", MAILPIT.getMappedPort(1025).toString()));
        for (String arg : args) {
            String[] setting = arg.split("=", 2);
            settings.put(setting[0], setting[1]);
        }
        return builder.run(settings.entrySet().stream()
                .map(setting -> setting.getKey() + "=" + setting.getValue())
                .toArray(String[]::new));
    }

    public static URI uri(ApplicationContext app, String path) {
        return URI.create("http://localhost:" + app.getEnvironment().getProperty("local.server.port") + path);
    }

    public static HttpResponse<String> get(URI uri, String... headers) {
        HttpRequest.Builder request = HttpRequest.newBuilder(uri);
        if (headers.length > 0) {
            request.headers(headers);
        }
        return send(request.build());
    }

    public static HttpResponse<String> send(HttpRequest request) {
        try {
            return HTTP.send(request, HttpResponse.BodyHandlers.ofString());
        } catch (IOException e) {
            throw new IllegalStateException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }

    public static URI mailpit(String path) {
        return URI.create("http://" + MAILPIT.getHost() + ":" + MAILPIT.getMappedPort(8025) + path);
    }

    public static Admin admin(KafkaContainer kafka) {
        return Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()));
    }

    public static void createTopics(KafkaContainer kafka, int partitions, String... names) {
        try (Admin admin = admin(kafka)) {
            admin.createTopics(Stream.of(names)
                            .map(name -> new NewTopic(name, partitions, (short) 1))
                            .toList())
                    .all()
                    .toCompletionStage()
                    .toCompletableFuture()
                    .join();
        }
    }

    private static void psql(String sql) {
        try {
            ExecResult result = POSTGRES.execInContainer(
                    "psql", "-U", POSTGRES.getUsername(), "-d", POSTGRES.getDatabaseName(), "-c", sql);
            if (result.getExitCode() != 0) {
                throw new IllegalStateException(result.getStderr());
            }
        } catch (IOException e) {
            throw new IllegalStateException(e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
