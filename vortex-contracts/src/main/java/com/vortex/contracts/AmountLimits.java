package com.vortex.contracts;

/**
 * The bounds that keep every amount inside what all three stores can hold exactly.
 *
 * <p>Redis keeps a balance as a signed 64-bit integer ({@code HINCRBY} fails beyond it), Java reads balances
 * as {@code long}, and PostgreSQL's {@code NUMERIC(20,0)} would happily hold more than either. So the limit is
 * set once, here, well inside 64 bits, and enforced where funds enter and where they are credited:
 * <ul>
 *   <li>the gateway refuses a deposit above its configured maximum (default {@link #DEFAULT_MAX_DEPOSIT}) and
 *       an order whose price, quantity or notional is above {@link #MAX_ORDER_AMOUNT};</li>
 *   <li>the ledger and the risk store refuse a credit that would take an account's
 *       {@code available + locked} above {@link #MAX_ACCOUNT_BALANCE}.</li>
 * </ul>
 * {@code MAX_ACCOUNT_BALANCE} is {@code Long.MAX_VALUE / 4}: the sum of an account's two buckets, and the sum
 * of two such accounts, still fit a {@code long}, so no addition on the Java side can overflow either.
 */
public final class AmountLimits {
    /** The most one account may hold of one asset, available and locked together: 2,305,843,009,213,693,951. */
    public static final long MAX_ACCOUNT_BALANCE = Long.MAX_VALUE / 4;
    /** Default cap on one deposit: 10^15 raw units. */
    public static final long DEFAULT_MAX_DEPOSIT = 1_000_000_000_000_000L;
    /**
     * The largest price, quantity or notional (price x quantity, or a market buy's cap) of one order: 10^18.
     * Below {@link #MAX_ACCOUNT_BALANCE}, so a hold that large can still be covered by one account.
     */
    public static final long MAX_ORDER_AMOUNT = 1_000_000_000_000_000_000L;

    private AmountLimits() {
    }
}
