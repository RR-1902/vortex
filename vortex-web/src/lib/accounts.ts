import { Exchange, type ExchangeOptions } from '../sim/exchange';

export const ACCOUNTS = [
  { id: 1, name: 'Ada' },
  { id: 2, name: 'Ben' },
  { id: 3, name: 'Chen' },
  { id: 4, name: 'Dee' },
] as const;

export function accountName(id: number): string {
  return ACCOUNTS.find((a) => a.id === id)?.name ?? `#${id}`;
}

/** A simulator with the four preset accounts funded. */
export function fundedExchange(opts: ExchangeOptions = {}, usd = 100_000, vtx = 1_000, accounts: readonly number[] = [1, 2, 3, 4]): Exchange {
  const ex = new Exchange(opts);
  for (const id of accounts) {
    ex.deposit(id, ex.symbol.quoteAsset, usd);
    ex.deposit(id, ex.symbol.baseAsset, vtx);
  }
  return ex;
}
