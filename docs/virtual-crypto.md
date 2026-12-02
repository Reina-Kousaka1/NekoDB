# Virtual crypto assets

NekoDB supports an opt-in `economy.crypto.v1` command definition for a small
guild-scoped token simulation. It is separate from the NekoCoin wallet and has
no real-money conversion, blockchain, external price feed, or external wallet.

The operator supplies one to sixteen token definitions. Each token has a
bounded lowercase ID, a mention-safe display name, and a fixed positive price
in whole NekoCoins. That configured rate is used for both buys and sells until
an operator deliberately publishes a newer definition. A definition change
can therefore change the redemption value of existing holdings; operators
should review and announce price changes before enabling them.

Supported actions are:

- `market`: list configured tokens and their current fixed rates.
- `wallet`: list this member's guild-scoped virtual token balances.
- `buy`: atomically debit NekoCoins and credit whole token units.
- `sell`: atomically debit token units and credit NekoCoins at the configured
  rate.

Each mutation writes the token balance, NekoCoin wallet, economy ledger entry,
and idempotency receipt in one storage transaction. Repeating the same key and
payload returns the saved result; reusing a key with a different payload is
rejected. Concurrent trades serialize through the same transaction boundary.
Balances are isolated by guild, a wallet may hold at most sixteen configured
token types, and a single trade or holding is bounded to one billion units.
All products are checked for integer overflow and insufficient funds/units
before commit.

Example operator definition:

```json
{
  "name": "crypto",
  "version": 1,
  "kind": "economy.crypto.v1",
  "enabled": false,
  "crypto_assets": [
    {"id": "moonstone", "name": "Moonstone", "price_nekocoins": 25},
    {"id": "star-dust", "name": "Star Dust", "price_nekocoins": 7}
  ]
}
```

Keep the definition disabled until the rates and names have been reviewed.
Register it through the separately authorized operator workflow; the bot
runtime needs only `command-execute`. Existing stock shares remain a distinct
simulation with their own price evolution and dividend rules.
