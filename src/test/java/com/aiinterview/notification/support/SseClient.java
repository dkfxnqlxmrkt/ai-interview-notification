package com.aiinterview.notification.support;

import static org.awaitility.Awaitility.await;

import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.stream.Stream;
import org.springframework.context.ApplicationContext;

/** 화면 대신 SSE에 연결해 받은 이벤트를 모은다. */
public final class SseClient {

    public static final String SUBSCRIBE = "/api/v1/notifications/subscribe";

    public record Event(String id, String name, String data) {}

    public final HttpResponse<Stream<String>> response;
    /** 서버가 연결을 닫으면 완료된다. 비정상으로 끊기면 예외로 완료된다. */
    public final CompletableFuture<Void> closed;

    private final List<Event> events = new CopyOnWriteArrayList<>();

    private String id;
    private String name;

    private SseClient(HttpResponse<Stream<String>> response) {
        this.response = response;
        this.closed =
                CompletableFuture.runAsync(() -> response.body().forEach(this::accept), Thread::startVirtualThread);
    }

    /** 연결하고 {@code CONNECTED}를 받을 때까지 기다린다. */
    public static SseClient connect(ApplicationContext app, long userId) throws Exception {
        HttpRequest request = HttpRequest.newBuilder(TestInfra.uri(app, SUBSCRIBE))
                .header("Authorization", "Bearer " + AccountStub.token(userId))
                .header("Accept", "text/event-stream")
                .build();
        SseClient client = new SseClient(TestInfra.HTTP.send(request, HttpResponse.BodyHandlers.ofLines()));
        await().until(() -> !client.named("CONNECTED").isEmpty());
        return client;
    }

    public List<Event> named(String eventName) {
        return events.stream().filter(event -> event.name().equals(eventName)).toList();
    }

    /** 이벤트를 받을 때까지 기다린 뒤, 중복으로 더 오는지 잠깐 지켜보고 모두 돌려준다. */
    public List<Event> awaitNamed(String eventName) throws InterruptedException {
        await().until(() -> !named(eventName).isEmpty());
        Thread.sleep(Duration.ofMillis(500));
        return named(eventName);
    }

    /** backend처럼 id → event → data 순서로 온다. */
    private void accept(String line) {
        if (line.startsWith("id:")) {
            id = value(line);
        } else if (line.startsWith("event:")) {
            name = value(line);
        } else if (line.startsWith("data:")) {
            events.add(new Event(id, name, value(line)));
            id = null;
        }
    }

    /** 콜론 뒤 공백 하나는 값이 아니다(SSE 규격). */
    private static String value(String line) {
        return line.substring(line.indexOf(':') + 1).replaceFirst("^ ", "");
    }
}
