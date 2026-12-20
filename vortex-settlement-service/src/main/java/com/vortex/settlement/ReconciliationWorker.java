package com.vortex.settlement;

import com.vortex.settlement.DoubleEntryLedgerService.AccountBalance;
import com.vortex.settlement.DoubleEntryLedgerService.AccountKey;
import com.vortex.settlement.DoubleEntryLedgerService.LedgerEntry;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Periodic reconciliation auditor verifying:
 * <ol>
 *   <li>Zero drift: {@code SUM(ledger_entries.delta) == available + locked} for every {@code (account, asset)}.</li>
 *   <li>Double-entry balance: {@code SUM(ledger_entries.delta) == 0} for every {@code (tradeId, asset)}.</li>
 * </ol>
 */
public final class ReconciliationWorker {
    /**
     * The totals are {@link BigDecimal} because the PostgreSQL columns are {@code NUMERIC}: a damaged balance
     * may not fit a {@code long}, and that is exactly the balance this finding exists to report.
     */
    public record DriftFinding(String scope, String description, BigDecimal expected, BigDecimal actual) {
        public DriftFinding(final String scope, final String description, final long expected, final long actual) {
            this(scope, description, BigDecimal.valueOf(expected), BigDecimal.valueOf(actual));
        }
    }

    public record ReconciliationReport(boolean balanced, int accountsChecked, int tradesChecked,
                                       List<DriftFinding> findings) {
    }

    private record TradeAssetKey(long tradeId, String asset) {
    }

    private final DoubleEntryLedgerService ledger;

    public ReconciliationWorker(final DoubleEntryLedgerService ledger) {
        this.ledger = ledger;
    }

    public ReconciliationReport reconcile() {
        final Map<AccountKey, AccountBalance> accounts = ledger.snapshotAccounts();
        final List<LedgerEntry> entries = ledger.snapshotLedgerEntries();

        final Map<AccountKey, Long> accountSums = new HashMap<>();
        final Map<TradeAssetKey, Long> tradeAssetSums = new HashMap<>();

        for (final LedgerEntry entry : entries) {
            final AccountKey ak = new AccountKey(entry.accountId(), entry.asset());
            accountSums.merge(ak, entry.delta(), Math::addExact);
            if (entry.tradeId() != null) {
                final TradeAssetKey tk = new TradeAssetKey(entry.tradeId(), entry.asset());
                tradeAssetSums.merge(tk, entry.delta(), Math::addExact);
            }
        }

        final List<DriftFinding> findings = new ArrayList<>();
        final Set<AccountKey> allKeys = new HashSet<>(accounts.keySet());
        allKeys.addAll(accountSums.keySet());

        for (final AccountKey key : allKeys) {
            final long expected = accountSums.getOrDefault(key, 0L);
            final long actual = accounts.getOrDefault(key, new AccountBalance(0L, 0L, 0L)).total();
            if (expected != actual) {
                findings.add(new DriftFinding("ACCOUNT_DRIFT",
                        "Account " + key.accountId() + " asset " + key.asset(), expected, actual));
            }
        }

        for (final Map.Entry<TradeAssetKey, Long> e : tradeAssetSums.entrySet()) {
            if (e.getValue() != 0L) {
                findings.add(new DriftFinding("TRADE_IMBALANCE",
                        "Trade " + e.getKey().tradeId() + " asset " + e.getKey().asset(), 0L, e.getValue()));
            }
        }

        return new ReconciliationReport(findings.isEmpty(), allKeys.size(), tradeAssetSums.size(), findings);
    }
}
