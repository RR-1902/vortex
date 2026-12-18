package com.vortex.matching.model;

public enum TimeInForce {
    /** Good-Til-Cancelled: unmatched remainder rests on the order book. */
    GTC,
    /** Immediate-Or-Cancel: match what is available immediately, cancel remainder. */
    IOC,
    /** Fill-Or-Kill: match entire quantity immediately or reject leaving book unchanged. */
    FOK
}
