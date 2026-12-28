package com.aiinterview.notification.support;

import static org.awaitility.Awaitility.await;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.TopicPartition;

/** Consumer Group {@code notification-email}의 상태를 브로커에서 확인한다. */
public final class EmailGroup {

    private static final String GROUP = "notification-email";

    private EmailGroup() {}

    /** 인스턴스가 파티션을 모두 나눠 갖고 시작 위치를 정할 때까지 기다린다. 처음 붙는 그룹은 최신 위치부터 읽으므로 그 전에 보낸 이벤트는 받지 못한다. */
    public static void awaitReady(int members) {
        try (Admin admin = TestInfra.admin(TestInfra.KAFKA)) {
            await().atMost(Duration.ofSeconds(60)).ignoreExceptions().until(() -> {
                ConsumerGroupDescription group =
                        admin.describeConsumerGroups(List.of(GROUP)).all().get().get(GROUP);
                return group.groupState() == GroupState.STABLE
                        && group.members().size() == members
                        && group.members().stream()
                                        .mapToInt(member -> member.assignment()
                                                .topicPartitions()
                                                .size())
                                        .sum()
                                == 3
                        && committed(admin).size() == 3;
            });
        }
    }

    /** 커밋한 위치가 토픽 끝과 같은지. 같으면 다시 띄워도 받을 메시지가 없다. */
    public static boolean caughtUp() throws Exception {
        try (Admin admin = TestInfra.admin(TestInfra.KAFKA)) {
            Map<TopicPartition, OffsetAndMetadata> committed = committed(admin);
            Map<TopicPartition, OffsetSpec> latest =
                    committed.keySet().stream().collect(Collectors.toMap(p -> p, p -> OffsetSpec.latest()));
            var ends = admin.listOffsets(latest).all().get();
            return committed.entrySet().stream()
                    .allMatch(entry -> entry.getValue().offset()
                            == ends.get(entry.getKey()).offset());
        }
    }

    private static Map<TopicPartition, OffsetAndMetadata> committed(Admin admin) throws Exception {
        return admin.listConsumerGroupOffsets(GROUP)
                .partitionsToOffsetAndMetadata()
                .get();
    }
}
