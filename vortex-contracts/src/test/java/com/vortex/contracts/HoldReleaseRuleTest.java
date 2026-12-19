package com.vortex.contracts;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class HoldReleaseRuleTest {

    @Test
    void finishedOrdersReleaseTheirHold() {
        assertTrue(HoldReleaseRule.releasesHold("FILLED", "NONE"));
        assertTrue(HoldReleaseRule.releasesHold("CANCELLED", "NONE"));
        assertTrue(HoldReleaseRule.releasesHold("CANCELLED", "MARKET_NOTIONAL_CAP"));
        assertTrue(HoldReleaseRule.releasesHold("REJECTED", "FOK_UNFILLABLE"));
        assertTrue(HoldReleaseRule.releasesHold("REJECTED", "INVALID_PRICE"));
    }

    @Test
    void eventsAboutOtherCommandsNeverReleaseALiveOrdersHold() {
        assertFalse(HoldReleaseRule.releasesHold("REJECTED", "ORDER_NOT_FOUND"));    // foreign or stale cancel
        assertFalse(HoldReleaseRule.releasesHold("REJECTED", "DUPLICATE_ORDER_ID")); // reused order id
        assertFalse(HoldReleaseRule.releasesHold("REJECTED", "INVALID_ORDER_ID"));
    }

    @Test
    void liveOrdersKeepTheirHold() {
        assertFalse(HoldReleaseRule.releasesHold("ACCEPTED", "NONE"));
        assertFalse(HoldReleaseRule.releasesHold("PARTIALLY_FILLED", "NONE"));
    }
}
