# Guild marketplace

NekoDB's `economy.marketplace.v1` command provides a bounded player-to-player
marketplace inside one application namespace and Discord guild. It exchanges
configured inventory items for Royal Ribbons; there is no real-money or
external-payment path.

## Command definition

Register a command named `market` with kind `economy.marketplace.v1`, enabled,
and one to 64 products. Each product is a canonical allowlist entry containing
only a valid `id` and safe plain-text `name`; price, stock, collection,
wardrobe, nail, and preview fields are not accepted. The name always comes from
this stored definition, never from a member's request. For example:

```json
{
  "name": "market",
  "version": 1,
  "kind": "economy.marketplace.v1",
  "enabled": true,
  "products": [
    { "id": "silver-bell", "name": "Silver Bell" },
    { "id": "moon-bow", "name": "Moon Bow" }
  ]
}
```

Register definitions while the database is stopped, using an admin principal
and the existing `nekodb-admin command` interface. The application principal
that runs the bot needs the `command-execute` grant for that namespace. Keep
the marketplace definition versioned using the existing command-definition
rules.

## Protocol operations

All operations use `command-execute`, `command: "market"`, an authenticated
application namespace, guild ID, and the acting member's user ID. `request_id`
is only correlation. Mutations also require a distinct `idempotency_key`.

| `marketplace_action` | Required fields | Atomic behavior |
| --- | --- | --- |
| `browse` | Optional `marketplace_cursor` | Returns up to eight active offers for the guild and an opaque next cursor. |
| `list` | `item_id`, positive `quantity` (maximum 10,000), positive `amount` per item, idempotency key | Removes the quantity from the member's available inventory and creates an escrowed offer in the same transaction. The member cannot list copies needed by currently equipped slots. |
| `buy` | `listing_id`, positive `quantity` (maximum 10,000), idempotency key | Debits the buyer, credits the seller, transfers escrowed inventory, updates or removes the offer, appends both wallet ledger entries, and stores the result in one transaction. |
| `cancel` | `listing_id`, idempotency key | Only the seller can cancel. Remaining escrow is returned and the offer is removed in one transaction. |

Prices are fixed when an offer is created. The buyer cannot purchase their own
offer. An offer is scoped to its original guild and cannot be read, bought, or
cancelled through another guild's namespace context. The store caps active
offers at 500 per guild and rejects operations that exceed the existing
inventory, wallet, receipt, or store limits.

Mutation receipts are durable. Replaying a request with the same idempotency
key and payload returns the original result. Reusing the key with a different
payload is rejected. Clients must never automatically retry a write with a new
key after an unknown commit outcome.

The marketplace does not add taxes, auctions, automatic expiration, seller
ratings, or administrative dispute handling. Offer cancellation and purchases
are the only ways to release remaining escrow. A successful store transaction
does not make the separate Discord response atomic; callers must retain the
original interaction's idempotency key when resolving an ambiguous network
result.
