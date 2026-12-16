# ADR-002: Explicit source schemas and UTC business timestamps

- Status: Accepted
- Date: 2026-12-16

## Context
The storefront changed event labels, price units, timestamp encoding, and customer ID types. App order timestamps can be shifted by an hour. Inferred schemas risk silent type changes or failed reads.

## Decision
Read each schema family with an explicit contract, normalize prices to decimal GHS, map `page_view`/`view` to `view` and `cart_add`/`add_to_cart` to `add_to_cart`, normalize customer identifiers, and use UTC for Spark timestamps (Ghana uses UTC). Preserve raw event labels, raw IDs, source generation, and source path. Correct an app order time only when it is linked to a purchase event and the order-minus-purchase gap is 3,600–3,660 seconds.

## Consequences
The curated funnel works across the platform change, and time corrections have event-level evidence. The original analyst report intentionally keeps its old labels for a faithful benchmark; its zeros for newer view/cart labels are a known limitation, not a business conclusion.

## Alternatives considered
- Infer a merged schema: rejected because source generations have incompatible fields and types.
- Shift every app order in a date range: rejected because it misclassifies edge cases without a linked purchase event.
