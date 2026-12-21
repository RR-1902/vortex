package com.vortex.contracts.kafka;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** M2 (third review): a recreated topic is refused, not silently consumed from offset 0. */
class TopicIdentityTest {
    /** The consumer's own record of the topic ids it read. */
    private static final class FakeStore implements TopicIdentity.Store {
        final Map<String, String> ids = new HashMap<>();

        @Override
        public Optional<String> recorded(final String topic) {
            return Optional.ofNullable(ids.get(topic));
        }

        @Override
        public void record(final String topic, final String topicId) {
            ids.put(topic, topicId);
        }
    }

    @Test
    void theFirstStartRecordsAndLaterStartsWithTheSameTopicsPass() throws Exception {
        final FakeStore store = new FakeStore();
        final Map<String, String> admin = Map.of("settlement.events", "id-a", "funds.commands", "id-b");
        assertEquals(List.of("funds.commands", "settlement.events"), TopicIdentity.verify("c", admin, store));
        assertEquals(List.of(), TopicIdentity.verify("c", admin, store));
        assertEquals(Map.of("settlement.events", "id-a", "funds.commands", "id-b"), store.ids);
    }

    @Test
    void aTopicWithAnotherIdIsRefusedAndNothingIsRecorded() throws Exception {
        final FakeStore store = new FakeStore();
        store.ids.put("settlement.events", "id-a");
        final TopicIdentity.TopicRecreatedException e = assertThrows(TopicIdentity.TopicRecreatedException.class,
                () -> TopicIdentity.verify("risk sync consumer", Map.of("settlement.events", "id-z",
                        "funds.commands", "id-b"), store));
        assertTrue(e.getMessage().contains("id-z") && e.getMessage().contains("id-a")
                && e.getMessage().contains("created again"), e.getMessage());
        assertEquals(Map.of("settlement.events", "id-a"), store.ids, "a refusal records nothing");
    }
}
