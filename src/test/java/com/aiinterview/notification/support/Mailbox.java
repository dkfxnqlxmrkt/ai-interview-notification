package com.aiinterview.notification.support;

import java.util.List;
import java.util.stream.StreamSupport;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

/** Mailpit이 실제로 받은 메일을 읽는다. */
public final class Mailbox {

    private static final JsonMapper JSON = JsonMapper.builder().build();

    private Mailbox() {}

    /** 이 주소로 온 메일의 원문(헤더 포함) */
    public static List<String> rawMessages(String email) {
        JsonNode found = JSON.readTree(TestInfra.get(TestInfra.mailpit("/api/v1/search?query=to:" + email))
                        .body())
                .get("messages");
        return StreamSupport.stream(found.spliterator(), false)
                .map(message -> TestInfra.get(TestInfra.mailpit(
                                "/api/v1/message/" + message.get("ID").asString() + "/raw"))
                        .body())
                .toList();
    }

    public static String messageId(String rawMessage) {
        return rawMessage
                .lines()
                .filter(line -> line.regionMatches(true, 0, "Message-ID:", 0, 11))
                .map(line -> line.substring(11).trim())
                .findFirst()
                .orElseThrow();
    }
}
