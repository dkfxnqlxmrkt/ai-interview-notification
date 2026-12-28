package com.aiinterview.notification.global;

import static com.aiinterview.notification.support.AccountStub.KEY;
import static com.aiinterview.notification.support.AccountStub.token;
import static com.nimbusds.jose.JWSAlgorithm.RS256;
import static com.nimbusds.jose.JWSAlgorithm.RS512;
import static org.assertj.core.api.Assertions.assertThat;

import com.aiinterview.notification.support.AccountStub;
import com.aiinterview.notification.support.Contracts;
import com.aiinterview.notification.support.SseClient;
import com.aiinterview.notification.support.TestInfra;
import com.nimbusds.jose.jwk.RSAKey;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.springframework.context.ConfigurableApplicationContext;

/** 토큰 확인과 공통 에러 응답 (설계 문서 3-2의 1-1, 1-3). */
class SecurityIntegrationTest {

    static final Duration TTL = Duration.ofMinutes(30);

    static ConfigurableApplicationContext app;

    @BeforeAll
    static void startApp() {
        app = TestInfra.startApp();
    }

    @AfterAll
    static void stopApp() {
        app.close();
        AccountStub.serveKeys(KEY);
    }

    @Test
    void 토큰이_없으면_401_UNAUTHORIZED() {
        assertError(TestInfra.get(TestInfra.uri(app, SseClient.SUBSCRIBE)), 401, "UNAUTHORIZED");
    }

    @Test
    void 잘못된_토큰은_401_INVALID_TOKEN() {
        RSAKey unknown = AccountStub.generateKey();
        RSAKey forged = new RSAKey.Builder(unknown).keyID(KEY.getKeyID()).build();

        assertInvalid("not-a-jwt");
        assertInvalid(token(unknown, RS256, 42, "ai-interview", TTL));
        assertInvalid(token(forged, RS256, 42, "ai-interview", TTL));
        assertInvalid(token(KEY, RS256, 42, "ai-interview", Duration.ofMinutes(-5)));
        assertInvalid(token(KEY, RS256, 42, "other", TTL));
        assertInvalid(token(KEY, RS512, 42, "ai-interview", TTL));
    }

    @Test
    void 키가_추가되면_새_kid의_토큰도_통과한다() throws Exception {
        RSAKey added = AccountStub.generateKey();
        SseClient.connect(app, 42);
        assertInvalid(token(added, RS256, 42, "ai-interview", TTL));

        AccountStub.serveKeys(KEY, added);

        assertThat(notFoundStatus(token(added, RS256, 42, "ai-interview", TTL))).isEqualTo(404);
        assertThat(notFoundStatus(token(42))).isEqualTo(404);
    }

    @Test
    void JWKS를_받지_못해도_앱은_뜨고_로그아웃되지_않게_500으로_답한다() {
        try (ConfigurableApplicationContext isolated = TestInfra.startApp("--ACCOUNT_BASE_URL=http://localhost:1")) {
            HttpResponse<String> response =
                    TestInfra.get(TestInfra.uri(isolated, SseClient.SUBSCRIBE), "Authorization", "Bearer " + token(42));

            assertError(response, 500, "INTERNAL_ERROR");
        }
    }

    @Test
    void 없는_경로와_메서드도_공통_형식으로_답한다() {
        String bearer = "Bearer " + token(42);

        assertError(TestInfra.get(TestInfra.uri(app, "/unknown"), "Authorization", bearer), 404, "NOT_FOUND");
        HttpRequest post = HttpRequest.newBuilder(TestInfra.uri(app, SseClient.SUBSCRIBE))
                .header("Authorization", bearer)
                .POST(HttpRequest.BodyPublishers.noBody())
                .build();
        assertError(TestInfra.send(post), 405, "METHOD_NOT_ALLOWED");
    }

    @Test
    void 허용한_Origin만_CORS를_통과한다() {
        HttpResponse<String> allowed = preflight(TestInfra.CORS_ORIGIN);
        assertThat(allowed.statusCode()).isEqualTo(200);
        assertThat(allowed.headers().firstValue("Access-Control-Allow-Origin")).hasValue(TestInfra.CORS_ORIGIN);

        assertThat(preflight("http://evil.example").statusCode()).isEqualTo(403);
    }

    private static HttpResponse<String> preflight(String origin) {
        return TestInfra.send(HttpRequest.newBuilder(TestInfra.uri(app, SseClient.SUBSCRIBE))
                .header("Origin", origin)
                .header("Access-Control-Request-Method", "GET")
                .header("Access-Control-Request-Headers", "authorization,x-trace-id")
                .method("OPTIONS", HttpRequest.BodyPublishers.noBody())
                .build());
    }

    /** 인증을 통과하면 없는 경로는 404, 통과하지 못하면 401이다. SSE를 열지 않고 인증만 확인한다. */
    private static int notFoundStatus(String token) {
        return TestInfra.get(TestInfra.uri(app, "/unknown"), "Authorization", "Bearer " + token)
                .statusCode();
    }

    private static void assertInvalid(String token) {
        assertError(
                TestInfra.get(TestInfra.uri(app, SseClient.SUBSCRIBE), "Authorization", "Bearer " + token),
                401,
                "INVALID_TOKEN");
    }

    private static void assertError(HttpResponse<String> response, int status, String code) {
        assertThat(response.statusCode()).isEqualTo(status);
        assertThat(Contracts.valid(Contracts.REST_ERROR, response.body())).contains("\"code\":\"" + code + "\"");
        assertThat(response.headers().firstValue("X-Trace-Id"))
                .hasValueSatisfying(traceId -> assertThat(response.body()).contains(traceId));
    }
}
