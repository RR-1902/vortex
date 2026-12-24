package com.vortex.gateway;

/**
 * Source of exchange order ids. Ids are assigned by the gateway, never by the client: they are global,
 * strictly increasing and never handed out twice, which is what lets the funds hold ({@code hold:<orderId>}),
 * the ledger's event ids ({@code lock-<orderId>}) and the engine's anti-replay window all key on the order id.
 */
public interface OrderIdAllocator {
    /** Returns the next id: positive and greater than every id returned before, across all gateways. */
    long next();
}
